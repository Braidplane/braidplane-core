package client

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	bq "github.com/Braidplane/braidplane-core/pkg/connector/bigquery"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestGuardedQueryDeniesFollowUpWithoutReturningRows(t *testing.T) {
	var calls atomic.Int32
	server := newTestServer(t, func(w http.ResponseWriter, request *http.Request) {
		calls.Add(1)
		assert.Equal(t, http.MethodPost, request.Method)
		assert.Equal(t, "/bigquery/v2/projects/fixture/queries", request.URL.Path)
		assert.Equal(t, "Bearer synthetic-query-budget-token", request.Header.Get("Authorization"))
		_, _ = io.WriteString(w, `{"jobComplete":true,"jobReference":{"projectId":"fixture","jobId":"fixture-job"},"schema":{"fields":[{"name":"id","type":"STRING"}]},"totalRows":"2","rows":[{"f":[{"v":"first"}]}],"pageToken":"next"}`)
	})
	client := newBudgetTestClient(t, server.URL)
	revoked := xerror.New(xerror.KindForbidden, "SYNTHETIC_GUARD_DENIED", "Synthetic authority revoked")
	ctx := providercall.WithCheck(transportsecurity.WithPlaintext(t.Context()), func(context.Context) error {
		if calls.Load() != 0 {
			return revoked
		}
		return nil
	})
	got, err := client.Query(ctx, QueryRequest{ProjectID: "fixture", SQL: "SELECT id"})
	var denied providercall.DispatchDeniedError
	require.ErrorAs(t, err, &denied)
	require.ErrorIs(t, err, revoked)
	require.Nil(t, got)
	require.EqualValues(t, 1, calls.Load())
}

func TestGuardedQueryRejectsPartialHTTPResponse(t *testing.T) {
	server := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusPartialContent)
		_, _ = io.WriteString(w, `{"jobComplete":true,"schema":{"fields":[{"name":"id","type":"STRING"}]},"rows":[{"f":[{"v":"first"}]}]}`)
	})
	client := newBudgetTestClient(t, server.URL)
	ctx := providercall.WithCheck(transportsecurity.WithPlaintext(t.Context()), func(context.Context) error { return nil })
	got, err := client.Query(ctx, QueryRequest{ProjectID: "fixture", SQL: "SELECT id"})
	require.ErrorIs(t, err, xerror.Unavailable(xerror.DataSource))
	require.Nil(t, got)
}

func TestQueryChecksJobOutcomeAfterWarnings(t *testing.T) {
	const job = `"jobReference":{"projectId":"fixture","jobId":"fixture-job","location":"EU"}`
	for _, status := range []struct {
		name, response string
		wantErr        error
		ordinary       bool
	}{
		{"warning only", `{"state":"DONE"}`, nil, false},
		{"terminal error", `{"state":"DONE","errorResult":{"reason":"backendError"}}`, xerror.SourceQueryInvalid(), false},
		{"ordinary terminal error", `{"state":"DONE","errorResult":{"reason":"backendError"}}`, xerror.SourceQueryInvalid(), true},
	} {
		t.Run(status.name, func(t *testing.T) {
			var calls atomic.Int32
			server := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
				switch calls.Add(1) {
				case 1:
					assert.Equal(t, "/bigquery/v2/projects/fixture/queries", r.URL.Path)
					_, _ = io.WriteString(w, `{"jobComplete":false,`+job+`,"errors":[{"reason":"warning"}]}`)
				case 2:
					assert.Equal(t, "/bigquery/v2/projects/fixture/queries/fixture-job", r.URL.Path)
					_, _ = io.WriteString(w, `{"jobComplete":true,`+job+`,"schema":{"fields":[{"name":"id","type":"STRING"}]},"totalRows":"1","rows":[{"f":[{"v":"first"}]}]}`)
				case 3:
					assert.Equal(t, "/bigquery/v2/projects/fixture/jobs/fixture-job", r.URL.Path)
					assert.Equal(t, "EU", r.URL.Query().Get("location"))
					_, _ = io.WriteString(w, `{`+job+`,"status":`+status.response+`}`)
				default:
					t.Error("unexpected provider call")
					http.NotFound(w, r)
				}
			})
			client := newBudgetTestClient(t, server.URL)
			ctx := transportsecurity.WithPlaintext(t.Context())
			if !status.ordinary {
				ctx = providercall.WithCheck(ctx, func(context.Context) error { return nil })
			}
			got, err := client.Query(ctx, QueryRequest{ProjectID: "fixture", Location: "EU", SQL: "SELECT id"})
			require.EqualValues(t, 3, calls.Load())
			if status.wantErr != nil {
				require.ErrorIs(t, err, status.wantErr)
				require.Nil(t, got)
				return
			}
			require.NoError(t, err)
			require.Equal(t, []map[string]any{{"id": "first"}}, got.Rows)
		})
	}
}

func TestQueryCancellationBeforePoll(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, waitForQueryPoll(ctx), xerror.Timeout(xerror.DataSource))
}

func TestQueryCancellationDuringPoll(t *testing.T) {
	ctx, cancel := context.WithCancel(transportsecurity.WithPlaintext(t.Context()))
	defer cancel()
	var calls atomic.Int32
	server := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			_, _ = io.WriteString(w, `{"jobComplete":false,"jobReference":{"projectId":"fixture","jobId":"pending"}}`)
			return
		}
		assert.Equal(t, http.MethodGet, r.Method)
		cancel()
		<-r.Context().Done()
	})
	got, err := newBudgetTestClient(t, server.URL).Query(ctx, QueryRequest{ProjectID: "fixture", SQL: "SELECT id"})
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	require.ErrorIs(t, err, xerror.Timeout(xerror.DataSource))
	require.Nil(t, got)
	require.EqualValues(t, 2, calls.Load())
}

func TestQueryPollsOnlyTheBoundPendingJob(t *testing.T) {
	const reference = `"jobReference":{"projectId":"fixture","jobId":"pending-job","location":"EU"}`
	const pending = `{"jobComplete":false,` + reference + `}`
	const firstPage = `{"jobComplete":true,` + reference + `,"pageToken":"next","schema":{"fields":[{"name":"id","type":"STRING"}]},"totalRows":"2","rows":[{"f":[{"v":"first"}]}]}`
	const finalPage = `{"jobComplete":true,` + reference + `,"totalRows":"2","rows":[{"f":[{"v":"second"}]}]}`
	for _, tc := range []struct {
		name             string
		responses        []string
		ordinary         bool
		revokeAfterStart bool
		wantErr          error
	}{
		{name: "ordinary_pending", ordinary: true, responses: []string{pending, pending, firstPage, finalPage}},
		{name: "ordinary_missing_job", ordinary: true, responses: []string{`{"jobComplete":false}`}, wantErr: xerror.Unavailable(xerror.Query)},
		{name: "ordinary_changed_job", ordinary: true, responses: []string{pending, strings.ReplaceAll(firstPage, `"pending-job"`, `"different-job"`)}, wantErr: xerror.Unavailable(xerror.Query)},
		{name: "complete_then_page", responses: []string{pending, pending, firstPage, finalPage}},
		{name: "revoked_before_poll", responses: []string{pending}, revokeAfterStart: true},
		{name: "foreign_initial_project", responses: []string{strings.ReplaceAll(pending, `"fixture"`, `"other"`)}, wantErr: xerror.Unavailable(xerror.Query)},
		{name: "changed_job_at_poll", responses: []string{pending, strings.ReplaceAll(firstPage, `"pending-job"`, `"different-job"`)}, wantErr: xerror.Unavailable(xerror.Query)},
		{name: "changed_schema_at_page", responses: []string{pending, pending, firstPage, strings.Replace(finalPage, `"rows":`, `"schema":{"fields":[{"name":"other","type":"STRING"}]},"rows":`, 1)}, wantErr: xerror.Unavailable(xerror.Query)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			server := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
				call := int(calls.Add(1))
				if call > len(tc.responses) {
					t.Errorf("unexpected query request %d", call)
					http.NotFound(w, r)
					return
				}
				if call == 1 {
					assert.Equal(t, http.MethodPost, r.Method)
					assert.Equal(t, "/bigquery/v2/projects/fixture/queries", r.URL.Path)
				} else {
					assert.Equal(t, http.MethodGet, r.Method)
					assert.Equal(t, "/bigquery/v2/projects/fixture/queries/pending-job", r.URL.Path)
					assert.Equal(t, "EU", r.URL.Query().Get("location"))
					if call == 4 {
						assert.Equal(t, "next", r.URL.Query().Get("pageToken"))
					} else {
						assert.Empty(t, r.URL.Query().Get("pageToken"))
					}
				}
				_, _ = io.WriteString(w, tc.responses[call-1])
			})
			client := newBudgetTestClient(t, server.URL)
			revoked := xerror.New(xerror.KindForbidden, "SYNTHETIC_GUARD_DENIED", "Synthetic authority revoked")
			ctx := providercall.WithCheck(transportsecurity.WithPlaintext(t.Context()), func(context.Context) error {
				if tc.revokeAfterStart && calls.Load() != 0 {
					return revoked
				}
				return nil
			})
			if tc.ordinary {
				ctx = transportsecurity.WithPlaintext(t.Context())
			}
			got, err := client.Query(ctx, QueryRequest{ProjectID: "fixture", Location: "EU", SQL: "SELECT id"})
			require.Equal(t, len(tc.responses), int(calls.Load()))
			switch {
			case tc.revokeAfterStart:
				var denied providercall.DispatchDeniedError
				require.ErrorAs(t, err, &denied)
				require.ErrorIs(t, err, revoked)
				require.Nil(t, got)
			case tc.wantErr != nil:
				require.ErrorIs(t, err, tc.wantErr)
				require.Nil(t, got)
			default:
				require.NoError(t, err)
				require.Equal(t, []map[string]any{{"id": "first"}, {"id": "second"}}, got.Rows)
			}
		})
	}
}

func TestQuerySharesByteBudgetAcrossPages(t *testing.T) {
	first := `{"jobComplete":true,"jobReference":{"projectId":"fixture","jobId":"fixture-job"},"schema":{"fields":[{"name":"id","type":"STRING"}]},"rows":[{"f":[{"v":"first"}]}],"pageToken":"next"}`
	second := `{"jobComplete":true,"rows":[{"f":[{"v":"second"}]}]}`
	for _, delta := range []int64{-1, 0} {
		t.Run(map[bool]string{true: "over", false: "boundary"}[delta < 0], func(t *testing.T) {
			calls := 0
			server := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
				calls++
				body := second
				if calls == 1 {
					body = first
				}
				_, _ = io.WriteString(w, body)
			})
			client := newBudgetTestClient(t, server.URL)
			got, err := client.Query(transportsecurity.WithPlaintext(t.Context()), QueryRequest{ProjectID: "fixture", SQL: "SELECT id", MaxResponseBytes: int64(len(first)+len(second)) + delta})
			require.Equal(t, 2, calls)
			if delta < 0 {
				require.ErrorIs(t, err, xerror.ExecutionResponseSizeExceeded())
				require.Nil(t, got)
				return
			}
			require.NoError(t, err)
			require.Equal(t, []map[string]any{{"id": "first"}, {"id": "second"}}, got.Rows)
		})
	}
}

func TestQueryStopsAtRequestedRowSentinel(t *testing.T) {
	for _, firstPageRows := range []int{1, 3} {
		t.Run(map[bool]string{true: "provider-overrun", false: "pagination"}[firstPageRows > 2], func(t *testing.T) {
			calls := 0
			server := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
				calls++
				rows := strings.Repeat(`{"f":[{"v":"row"}]},`, firstPageRows)
				if calls > 1 {
					rows = `{"f":[{"v":"row"}]},`
				}
				token := "next"
				if calls == 2 {
					token = "last"
				}
				if calls >= 3 {
					token = ""
				}
				_, _ = io.WriteString(w, `{"jobComplete":true,"jobReference":{"projectId":"fixture","jobId":"fixture-job"},"schema":{"fields":[{"name":"id","type":"STRING"}]},"rows":[`+strings.TrimSuffix(rows, ",")+`],"pageToken":"`+token+`"}`)
			})
			client := newBudgetTestClient(t, server.URL)
			got, err := client.Query(transportsecurity.WithPlaintext(t.Context()), QueryRequest{ProjectID: "fixture", SQL: "SELECT id", MaxResultRows: 2})
			require.NoError(t, err)
			require.Len(t, got.Rows, 2)
			if firstPageRows > 2 {
				require.Equal(t, 1, calls)
			} else {
				require.Equal(t, 2, calls)
			}
		})
	}
}

func TestQueryChargesEmptyContinuingPages(t *testing.T) {
	first := `{"jobComplete":true,"jobReference":{"projectId":"fixture","jobId":"fixture-job"},"pageToken":"same"}`
	page := `{"jobComplete":true,"pageToken":"next"}`
	calls := 0
	server := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		calls++
		body := page
		if calls == 1 {
			body = first
		} else if calls >= 4 {
			body = `{"jobComplete":true}`
		}
		_, _ = io.WriteString(w, body)
	})
	client := newBudgetTestClient(t, server.URL)
	got, err := client.Query(transportsecurity.WithPlaintext(t.Context()), QueryRequest{ProjectID: "fixture", SQL: "SELECT id", MaxResponseBytes: int64(len(first) + len(page))})
	require.ErrorIs(t, err, xerror.ExecutionResponseSizeExceeded())
	require.Nil(t, got)
	require.Equal(t, 2, calls, "an exhausted budget must not reset to the default on the next request")
}

func TestQueryBoundsSparseRowExpansion(t *testing.T) {
	name := strings.Repeat("column", 24)
	rows := []map[string]any{{name: nil}, {name: nil}, {name: nil}, {name: nil}}
	encoded, err := json.Marshal(rows)
	require.NoError(t, err)
	body := `{"jobComplete":true,"schema":{"fields":[{"name":"` + name + `","type":"STRING"}]},"rows":[{},{},{},{}]}`
	for _, delta := range []int64{-1, 0} {
		t.Run(map[bool]string{true: "over", false: "boundary"}[delta < 0], func(t *testing.T) {
			server := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
				_, _ = io.WriteString(w, body)
			})
			client := newBudgetTestClient(t, server.URL)
			got, err := client.Query(transportsecurity.WithPlaintext(t.Context()), QueryRequest{ProjectID: "fixture", SQL: "SELECT id", MaxResponseBytes: int64(len(encoded)) + delta})
			if delta < 0 {
				require.ErrorIs(t, err, xerror.ExecutionResponseSizeExceeded())
				require.Nil(t, got)
				return
			}
			require.NoError(t, err)
			require.Equal(t, rows, got.Rows)
		})
	}
}

func TestQueryKeepsDuplicateNamesAndTrailingEmptyPages(t *testing.T) {
	calls := 0
	server := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		calls++
		body := `{"jobComplete":true}`
		if calls == 1 {
			body = `{"jobComplete":true,"jobReference":{"projectId":"fixture","jobId":"fixture-job"},"schema":{"fields":[{"name":"id","type":"STRING"},{"name":"id","type":"STRING"}]},"rows":[{"f":[{"v":"discarded"},{"v":"kept"}]}],"pageToken":"empty"}`
		}
		_, _ = io.WriteString(w, body)
	})
	client := newBudgetTestClient(t, server.URL)
	got, err := client.Query(transportsecurity.WithPlaintext(t.Context()), QueryRequest{ProjectID: "fixture", SQL: "SELECT id", MaxResultRows: 2})
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"id": "kept"}}, got.Rows)
	require.Equal(t, 2, calls)
}

func TestQueryRejectsSchemaChangesBetweenPages(t *testing.T) {
	calls := 0
	server := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		calls++
		body := `{"jobComplete":true,"schema":{"fields":[{"name":"new","type":"STRING"}]},"rows":[{"f":[{"v":"second"}]}]}`
		if calls == 1 {
			body = `{"jobComplete":true,"jobReference":{"projectId":"fixture","jobId":"fixture-job"},"schema":{"fields":[{"name":"old","type":"STRING"}]},"rows":[{"f":[{"v":"first"}]}],"pageToken":"next"}`
		}
		_, _ = io.WriteString(w, body)
	})
	client := newBudgetTestClient(t, server.URL)
	got, err := client.Query(transportsecurity.WithPlaintext(t.Context()), QueryRequest{ProjectID: "fixture", SQL: "SELECT id", MaxResponseBytes: 1024})
	require.ErrorIs(t, err, xerror.Unavailable(xerror.Query))
	require.Nil(t, got)
	require.Equal(t, 2, calls)
}

func TestQueryRejectsRowsWithoutSchema(t *testing.T) {
	server := newTestServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"jobComplete":true,"rows":[{"f":[{"v":"first"}]}]}`)
	})
	client := newBudgetTestClient(t, server.URL)
	got, err := client.Query(transportsecurity.WithPlaintext(t.Context()), QueryRequest{ProjectID: "fixture", SQL: "SELECT id"})
	require.ErrorIs(t, err, xerror.Unavailable(xerror.Query))
	require.Nil(t, got)
}

func newBudgetTestClient(t *testing.T, baseURL string) *Client {
	t.Helper()
	client, err := New(transportsecurity.WithPlaintext(t.Context()), Config{BaseURL: baseURL, AllowPrivateHosts: true}, fixtureOAuthCredential("synthetic-query-budget-token", bq.FullScope))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	return client
}
