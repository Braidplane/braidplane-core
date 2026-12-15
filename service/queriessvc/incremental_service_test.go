package queriessvc_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	httpconnector "github.com/Braidplane/braidplane-core/connector/http"
	"github.com/Braidplane/braidplane-core/connector/hubspot"
	"github.com/Braidplane/braidplane-core/connector/s3"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/hubspot/crm"
	"github.com/Braidplane/braidplane-core/pkg/must"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelineruntime "github.com/Braidplane/braidplane-core/pkg/pipeline/runtime"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/fakes"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	qrepo "github.com/Braidplane/braidplane-core/postgres/queries"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

func TestExecuteIncrementalInjectsCheckpointParamsForSavedQuery(t *testing.T) {
	t.Parallel()

	orgSlug := must.Slug("acme")
	dsSlug := must.Slug("postgres-main")
	querySlug := must.Slug("list-users-incremental")
	events := &fakeQueryEventRecorder{}
	queryRepo := incrementalQueryRepo(t, dsSlug, querySlug)
	dsService := incrementalDataSourceService(t, dsSlug, model.DataSourceTypePostgres)

	connectorFactory := func(
		_ context.Context,
		dsType model.DataSourceType,
		_,
		credentialsJSON []byte,
	) (connector.Connector, error) {
		require.Equal(t, model.DataSourceTypePostgres, dsType)
		require.JSONEq(t, `{"username":"svc-user","password":"secret-password"}`, string(credentialsJSON))

		mockConnector := testutil.NewFakeSQLConnector()
		mockConnector.ExecuteFn = func(
			_ context.Context,
			queryData json.RawMessage,
			params map[string]types.TypedParam,
		) (*result.ExecutionResult, error) {
			require.JSONEq(
				t,
				`{"sql":"SELECT id, updated_at FROM users WHERE updated_at > {{runtime.incremental.lower_bound.value}}"}`,
				string(queryData),
			)
			require.Equal(t, "active", params["status"].Value)
			require.Equal(t, "2026-05-24T10:00:00Z", params["runtime.incremental.lower_bound.value"].Value)
			require.Equal(t, "cursor-1", params["runtime.incremental.lower_bound.cursor"].Value)
			require.Equal(t, "2026-05-24T11:00:00Z", params["runtime.incremental.upper_bound.value"].Value)
			require.Equal(t, "cursor-2", params["runtime.incremental.upper_bound.cursor"].Value)

			return result.NewSQLResult(
				"postgres",
				&result.SQLResult{
					Rows: []map[string]any{{
						"id":         int64(1),
						"updated_at": "2026-05-24T10:30:00Z",
					}},
					ColumnNames: []string{"id", "updated_at"},
					RowCount:    1,
				},
				1,
				nil,
			), nil
		}
		return mockConnector, nil
	}

	svc, err := newTestServiceWithEvents(queryRepo, dsService, nil, connectorFactory, events)
	require.NoError(t, err)

	_, observation, err := svc.ExecuteIncremental(
		context.Background(),
		orgSlug,
		dsSlug,
		querySlug,
		map[string]any{"status": "active"},
		incrementalServiceCheckpointInput(),
	)

	require.NoError(t, err)
	require.NotNil(t, observation)
	require.JSONEq(t, `{"value":"2026-05-24T11:00:00Z","cursor":"cursor-2"}`, string(observation.ObservedUpperBound))
	require.Len(t, events.calls, 1)
	metadata := fmt.Sprint(events.calls[0].Metadata)
	require.Contains(t, metadata, "parameter_keys")
	require.NotContains(t, metadata, "secret-password")
	require.NotContains(t, metadata, "2026-05-24T10:00:00Z")
	require.NotContains(t, metadata, "2026-05-24T11:00:00Z")
	require.NotContains(t, metadata, "cursor-1")
	require.NotContains(t, metadata, "cursor-2")
}

func TestExecuteInlineIncrementalInjectsCheckpointParams(t *testing.T) {
	t.Parallel()

	orgSlug := must.Slug("acme")
	dsSlug := must.Slug("customer-api")
	dsService := incrementalDataSourceService(t, dsSlug, model.DataSourceTypeHTTP)

	connectorFactory := func(
		_ context.Context,
		dsType model.DataSourceType,
		_,
		credentialsJSON []byte,
	) (connector.Connector, error) {
		require.Equal(t, model.DataSourceTypeHTTP, dsType)
		require.JSONEq(t, `{"username":"svc-user","password":"secret-password"}`, string(credentialsJSON))

		mockConnector := testutil.NewFakeSQLConnector()
		mockConnector.ExecuteFn = func(
			_ context.Context,
			queryData json.RawMessage,
			params map[string]types.TypedParam,
		) (*result.ExecutionResult, error) {
			require.JSONEq(
				t,
				`{"method":"GET","path":"/users","query_params":{"cursor":"{{runtime.incremental.lower_bound.cursor}}"}}`,
				string(queryData),
			)
			require.Equal(t, "cursor-1", params["runtime.incremental.lower_bound.cursor"].Value)
			require.Nil(t, params["runtime.incremental.upper_bound.cursor"].Value)

			return result.NewHTTPResult(&result.HTTPResult{
				StatusCode: 200,
				Headers:    map[string]string{"Content-Type": "application/json"},
				Body:       json.RawMessage(`{"items":[],"next_page_token":"cursor-3","secret_payload":"do-not-diagnose"}`),
			}, 1, nil), nil
		}
		return mockConnector, nil
	}

	svc, err := newTestService(&testutil.FakeQueryRepository{}, dsService, nil, connectorFactory)
	require.NoError(t, err)

	_, observation, err := svc.ExecuteInlineIncremental(
		context.Background(),
		orgSlug,
		dsSlug,
		map[string]any{
			"method":       "GET",
			"path":         "/users",
			"query_params": map[string]any{"cursor": "{{runtime.incremental.lower_bound.cursor}}"},
		},
		map[string]any{},
		func() *pipelinerun.IncrementalCheckpointInput {
			checkpoint := incrementalServiceCheckpointInput()
			checkpoint.Lookup.CheckpointKind = "cursor"
			checkpoint.Lookup.IncrementalCursor = "next_page_token"
			checkpoint.UpperBound = nil
			return checkpoint
		}(),
	)

	require.NoError(t, err)
	require.NotNil(t, observation)
	require.JSONEq(t, `{"cursor":"cursor-3"}`, string(observation.ObservedUpperBound))
	require.NotContains(t, string(observation.DisplayMetadata), "do-not-diagnose")
}

func incrementalQueryRepo(
	t *testing.T,
	dsSlug, querySlug slug.Slug,
) *testutil.FakeQueryRepository {
	t.Helper()

	queryRepo := &testutil.FakeQueryRepository{}
	queryRepo.FindBySlugFn = func(
		context.Context,
		postgres.DBTX,
		slug.Slug,
		slug.Slug,
		slug.Slug,
	) (*qrepo.Query, []*qrepo.QueryParameter, error) {
		return &qrepo.Query{
				Slug: querySlug,
				Name: "List Users Incremental",
				Data: []byte(
					`{"statement":"{\"sql\":\"SELECT id, updated_at FROM users WHERE updated_at > {{runtime.incremental.lower_bound.value}}\"}"}`,
				),
				DataSourceSlug: dsSlug,
			}, []*qrepo.QueryParameter{
				{
					Slug:     must.Slug("status"),
					Name:     "status",
					DataType: "text",
				},
			}, nil
	}
	queryRepo.CreateExecutionFn = func(
		_ context.Context,
		_ postgres.DBTX,
		_, _, _ slug.Slug,
		params *qrepo.CreateExecutionParams,
	) (*qrepo.QueryExecution, error) {
		return &qrepo.QueryExecution{Slug: params.Slug}, nil
	}
	return queryRepo
}

func incrementalDataSourceService(
	t *testing.T,
	dsSlug slug.Slug,
	dsType model.DataSourceType,
) *fakes.DataSourceService {
	t.Helper()

	dsService := &fakes.DataSourceService{}
	dsService.FindBySlugFn = func(
		context.Context,
		slug.Slug,
		slug.Slug,
	) (*datasourcessvc.DataSource, error) {
		return &datasourcessvc.DataSource{
			Slug:                 dsSlug,
			Type:                 dsType,
			IsActive:             true,
			Config:               json.RawMessage(`{}`),
			EncryptedCredentials: mustEncryptTestCredentials(t, `{"username":"svc-user","password":"secret-password"}`),
		}, nil
	}
	return dsService
}

func incrementalServiceCheckpointInput() *pipelinerun.IncrementalCheckpointInput {
	return &pipelinerun.IncrementalCheckpointInput{
		Lookup: pipelinerun.IncrementalCheckpointLookup{
			PipelineSlug:        must.Slug("users-sync"),
			SourceStepSlug:      must.Slug("fetch-users"),
			CheckpointNamespace: "normal",
			CheckpointKind:      "watermark",
			IncrementalField:    "updated_at",
		},
		LowerBound: json.RawMessage(`{"value":"2026-05-24T10:00:00Z","cursor":"cursor-1"}`),
		UpperBound: json.RawMessage(`{"value":"2026-05-24T11:00:00Z","cursor":"cursor-2"}`),
	}
}

func TestHTTPPaginationCheckpointObservation(t *testing.T) {
	for _, failSecond := range []bool{false, true} {
		t.Run(fmt.Sprint("fail-second=", failSecond), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch {
				case r.URL.Query().Get("after") == "cursor-1":
					_, _ = fmt.Fprint(w, `{"items":[1],"next":"page-2","checkpoint":"must-not-commit"}`)
				case failSecond:
					w.WriteHeader(http.StatusTooManyRequests)
				default:
					_, _ = fmt.Fprint(w, `{"items":[2],"next":null,"checkpoint":"batch-complete"}`)
				}
			}))
			defer server.Close()
			dsSlug := must.Slug("customer-api")
			factory := func(ctx context.Context, _ model.DataSourceType, _, _ []byte) (connector.Connector, error) {
				return httpconnector.New(transportsecurity.WithPlaintext(ctx), httpconnector.Config{BaseURL: server.URL, AllowPrivateHosts: true}, httpconnector.Credentials{})
			}
			svc, err := newTestService(&testutil.FakeQueryRepository{}, incrementalDataSourceService(t, dsSlug, model.DataSourceTypeHTTP), nil, factory)
			require.NoError(t, err)
			checkpoint := incrementalServiceCheckpointInput()
			checkpoint.Lookup.CheckpointKind = "cursor"
			checkpoint.Lookup.IncrementalCursor = "checkpoint"
			checkpoint.LowerBound = json.RawMessage(`{"cursor":"cursor-1"}`)
			checkpoint.UpperBound = nil
			_, observation, err := svc.ExecuteInlineIncremental(context.Background(), must.Slug("acme"), dsSlug, map[string]any{
				"method": "GET", "path": "/items", "query_params": map[string]any{"after": "{{runtime.incremental.lower_bound.cursor}}"},
				"pagination": map[string]any{"cursor_param": "after", "records_path": "items", "next_cursor_path": "next", "max_pages": 3, "timeout_seconds": 2},
			}, nil, checkpoint)
			if failSecond {
				require.Contains(t, xerror.PublicDetail(err), "status 429")
				require.Nil(t, observation)
			} else {
				require.NoError(t, err)
				require.NotNil(t, observation)
				require.JSONEq(t, `{"cursor":"batch-complete"}`, string(observation.ObservedUpperBound))
			}
			require.JSONEq(t, `{"cursor":"cursor-1"}`, string(checkpoint.LowerBound))
		})
	}
}

func TestHTTPWatermarkPaginationStableWindow(t *testing.T) {
	for _, traversal := range []string{"cursor", "next_link", "search"} {
		outcomes := []string{"success", "retry", "empty", "invalid", "failure", "cancel"}
		if traversal == "search" {
			outcomes = append(outcomes, "pending", "partial")
		}
		for _, execution := range []string{"inline", "saved", "snapshot"} {
			for _, outcome := range outcomes {
				t.Run(fmt.Sprintf("%s/%s/%s", traversal, execution, outcome), func(t *testing.T) {
					ctx, cancel := context.WithCancel(context.Background())
					defer cancel()
					requests := 0
					server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						requests++
						if traversal == "search" {
							var body map[string]string
							assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
							assert.Equal(t, "POST", r.Method)
							assert.Empty(t, r.URL.RawQuery)
							assert.Equal(t, "2026-05-24T09:55:00Z", body["updated_since"])
							assert.Equal(t, "2026-05-24T11:00:00Z", body["updated_until"])
							if requests > 1 {
								assert.Equal(t, "page-2", body["after"])
							}
						} else {
							assert.Equal(t, "2026-05-24T09:55:00Z", r.URL.Query().Get("updated_since"))
							assert.Equal(t, "2026-05-24T11:00:00Z", r.URL.Query().Get("updated_until"))
						}
						w.Header().Set("Content-Type", "application/json")
						if outcome == "empty" {
							_, _ = fmt.Fprint(w, `{"items":[],"next":null}`)
							return
						}
						if requests == 1 {
							next := "page-2"
							if traversal == "next_link" {
								query := r.URL.Query()
								query.Set("after", "page-2")
								next = "?" + query.Encode()
							}
							_ = json.NewEncoder(w).Encode(map[string]any{"items": []map[string]string{{"updated_at": "2026-05-24T10:30:00Z"}}, "next": next})
							return
						}
						if traversal != "search" {
							assert.Equal(t, "page-2", r.URL.Query().Get("after"))
						}
						if outcome == "retry" && requests == 2 {
							w.Header().Set("Retry-After", "0")
							w.WriteHeader(http.StatusTooManyRequests)
							return
						}
						switch outcome {
						case "pending":
							w.WriteHeader(http.StatusAccepted)
							_, _ = fmt.Fprint(w, `{"items":[],"status":"pending"}`)
						case "partial":
							w.WriteHeader(http.StatusPartialContent)
							_, _ = fmt.Fprint(w, `{"items":[]}`)
						case "failure":
							w.WriteHeader(http.StatusServiceUnavailable)
						case "cancel":
							cancel()
							<-r.Context().Done()
						case "invalid":
							_, _ = fmt.Fprint(w, `{"items":[{"updated_at":"bad"}],"next":null}`)
						default:
							_, _ = fmt.Fprint(w, `{"items":[{"updated_at":"2026-05-24T10:30:00Z"}],"next":null}`)
						}
					}))
					defer server.Close()
					ds := must.Slug("customer-api")
					operation := map[string]any{"method": "GET", "path": "/items", "query_params": map[string]any{"updated_since": "{{runtime.incremental.lower_bound.value}}", "updated_until": "{{runtime.incremental.upper_bound.value}}"}, "pagination": map[string]any{"cursor_param": "after", "records_path": "items", "next_cursor_path": "next", "max_pages": 3, "timeout_seconds": 2}}
					if traversal == "search" {
						operation["method"] = "POST"
						operation["body"] = operation["query_params"]
						delete(operation, "query_params")
						pagination := operation["pagination"].(map[string]any)
						delete(pagination, "cursor_param")
						pagination["search_cursor_field"] = "after"
					}
					if traversal == "next_link" {
						pagination := operation["pagination"].(map[string]any)
						delete(pagination, "cursor_param")
						delete(pagination, "next_cursor_path")
						pagination["next_link_path"] = "next"
					}
					repo := incrementalQueryRepo(t, ds, must.Slug("list-items"))
					find := repo.FindBySlugFn
					repo.FindBySlugFn = func(ctx context.Context, db postgres.DBTX, org, source, query slug.Slug) (*qrepo.Query, []*qrepo.QueryParameter, error) {
						q, _, err := find(ctx, db, org, source, query)
						statement, marshalErr := json.Marshal(operation)
						require.NoError(t, marshalErr)
						q.Data, marshalErr = json.Marshal(map[string]any{"statement": string(statement)})
						require.NoError(t, marshalErr)
						return q, nil, err
					}
					factory := func(ctx context.Context, _ model.DataSourceType, _, _ []byte) (connector.Connector, error) {
						return httpconnector.New(transportsecurity.WithPlaintext(ctx), httpconnector.Config{BaseURL: server.URL, AllowPrivateHosts: true}, httpconnector.Credentials{})
					}
					svc, err := newTestServiceWithLimits(repo, incrementalDataSourceService(t, ds, model.DataSourceTypeHTTP), nil, factory, queriessvc.ExecutionLimits{HTTPRetryAttempts: 2})
					require.NoError(t, err)
					checkpoint := incrementalServiceCheckpointInput()
					checkpoint.Lookup.OperationType = "http"
					checkpoint.Lookup.IncrementalField = "items[].updated_at"
					checkpoint.Lookup.IncrementalLookback = "5m"
					checkpoint.LowerBound = json.RawMessage(`{"value":"2026-05-24T10:00:00Z"}`)
					checkpoint.UpperBound = json.RawMessage(`{"value":"2026-05-24T11:00:00Z"}`)
					var observation *pipelinerun.IncrementalCheckpointObservation
					switch execution {
					case "saved":
						_, observation, err = svc.ExecuteIncremental(ctx, must.Slug("acme"), ds, must.Slug("list-items"), nil, checkpoint)
					case "snapshot":
						statement, marshalErr := json.Marshal(operation)
						require.NoError(t, marshalErr)
						data, marshalErr := json.Marshal(map[string]any{"statement": string(statement)})
						require.NoError(t, marshalErr)
						_, observation, err = svc.ExecuteSnapshot(ctx, must.Slug("acme"), ds, contractplan.OperationContent{Data: data}, nil, checkpoint)
					default:
						_, observation, err = svc.ExecuteInlineIncremental(ctx, must.Slug("acme"), ds, operation, nil, checkpoint)
					}
					if outcome == "success" || (outcome == "retry" && traversal != "search") || outcome == "empty" {
						require.NoError(t, err)
						require.NotNil(t, observation)
						require.JSONEq(t, `{"value":"2026-05-24T11:00:00Z"}`, string(observation.ObservedUpperBound))
					} else {
						require.Error(t, err)
						require.Nil(t, observation)
					}
				})
			}
		}
	}
}

func TestCompanyChangesCheckpoint(t *testing.T) {
	t.Parallel()
	const start = "2026-05-01T10:00:00Z"
	const cutoff = "2026-05-01T11:00:00.123Z"
	for _, tc := range []struct {
		name, previous, lower         string
		snapshot, empty, fail, frozen bool
	}{
		{name: "initial", lower: start},
		{name: "clamp", previous: "2026-05-01T10:01:00Z", lower: start, empty: true},
		{name: "late", previous: "2026-05-01T10:30:00Z", lower: "2026-05-01T10:25:00Z", snapshot: true},
		{name: "retry", previous: "2026-05-01T10:25:00Z", lower: "2026-05-01T10:25:00Z", frozen: true},
		{name: "interrupted", lower: start, fail: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var body struct {
					Groups []struct {
						Filters []struct {
							Value string `json:"value"`
						} `json:"filters"`
					} `json:"filterGroups"`
					After string `json:"after"`
				}
				if !assert.NoError(t, json.NewDecoder(r.Body).Decode(&body)) || !assert.Len(t, body.Groups, 1) || !assert.Len(t, body.Groups[0].Filters, 2) {
					return
				}
				for i, s := range []string{tc.lower, cutoff} {
					stamp, err := time.Parse(time.RFC3339Nano, s)
					assert.NoError(t, err)
					assert.Equal(t, fmt.Sprint(stamp.UnixMilli()), body.Groups[0].Filters[i].Value)
				}
				if tc.empty {
					_, _ = fmt.Fprint(w, `{"total":0,"results":[]}`)
					return
				}
				if body.After != "" {
					if tc.fail {
						w.WriteHeader(http.StatusTooManyRequests)
						return
					}
					_, _ = fmt.Fprint(w, `{"total":2,"results":[{"id":"12","archived":false,"properties":{"hs_lastmodifieddate":"2026-05-01T10:29:00Z"}}]}`)
					return
				}
				_, _ = fmt.Fprint(w, `{"total":2,"results":[{"id":"11","archived":false,"properties":{"hs_lastmodifieddate":"2026-05-01T10:29:00Z"}}],"paging":{"next":{"after":"42"}}}`)
			}))
			defer server.Close()
			ds := must.Slug("companies")
			factory := func(ctx context.Context, _ model.DataSourceType, _, _ []byte) (connector.Connector, error) {
				return hubspot.New(transportsecurity.WithPlaintext(ctx), crm.Config{BaseURL: server.URL, AllowPrivateHosts: true}, hubspot.Credentials{PrivateAppToken: "synthetic"})
			}
			svc, err := newTestServiceWithLimits(incrementalQueryRepo(t, ds, must.Slug("read-companies")), incrementalDataSourceService(t, ds, model.DataSourceTypeHubSpot), nil, factory, queriessvc.ExecutionLimits{})
			require.NoError(t, err)
			op := map[string]any{"type": "hubspot", "operation": "company_changes", "object_type": "companies", "modified_from": start, "limit": 1}
			cp := incrementalServiceCheckpointInput()
			cp.Lookup.OperationType = "hubspot"
			cp.Lookup.IncrementalField = "hs_lastmodifieddate"
			cp.Lookup.IncrementalLookback = "5m"
			cp.LowerBound, cp.UpperBound = nil, nil
			if tc.previous != "" {
				cp.LowerBound = json.RawMessage(`{"value":"` + tc.previous + `"}`)
			}
			if tc.frozen {
				cp.UpperBound = json.RawMessage(`{"value":"` + cutoff + `"}`)
				cp.Window = &pipelinerun.IncrementalSourceWindow{LowerBound: cp.LowerBound, UpperBound: cp.UpperBound}
			}
			at := time.Date(2026, 5, 1, 11, 0, 0, 123999999, time.UTC)
			if tc.frozen {
				at = at.Add(time.Hour)
			}
			ctx := pipelineruntime.WithExecutionContext(t.Context(), pipelineruntime.ExecutionContext{At: at})
			var observation *pipelinerun.IncrementalCheckpointObservation
			if tc.snapshot {
				statement, marshalErr := json.Marshal(op)
				require.NoError(t, marshalErr)
				data, marshalErr := json.Marshal(map[string]string{"statement": string(statement)})
				require.NoError(t, marshalErr)
				_, observation, err = svc.ExecuteSnapshot(ctx, must.Slug("acme"), ds, contractplan.OperationContent{Data: data}, nil, cp)
			} else {
				_, observation, err = svc.ExecuteInlineIncremental(ctx, must.Slug("acme"), ds, op, nil, cp)
			}
			if tc.fail {
				require.Error(t, err)
				require.Nil(t, observation)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, observation)
			require.JSONEq(t, `{"value":"`+tc.lower+`"}`, string(observation.ObservedLowerBound))
			require.JSONEq(t, `{"value":"`+cutoff+`"}`, string(observation.ObservedUpperBound))
			if !tc.frozen {
				require.Empty(t, cp.UpperBound)
			}
			if tc.empty {
				require.JSONEq(t, `{"record_count":0}`, string(observation.DisplayMetadata))
			} else {
				require.JSONEq(t, `{"record_count":2}`, string(observation.DisplayMetadata))
			}
		})
	}
}

func TestS3CheckpointOnlyAcceptsCompleteMatchingInventory(t *testing.T) {
	t.Parallel()
	var downloads atomic.Int32
	var changed atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Has("versions") {
			w.Header().Set("Content-Type", "application/xml")
			entry := "<Version><Key>orders/a</Key><VersionId>v1</VersionId><IsLatest>true</IsLatest></Version>"
			if changed.Load() {
				entry = "<DeleteMarker><Key>orders/a</Key><VersionId>d1</VersionId><IsLatest>true</IsLatest></DeleteMarker>"
			}
			_, _ = fmt.Fprint(w, "<ListVersionsResult><Name>fixture</Name><Prefix>orders/</Prefix><IsTruncated>false</IsTruncated>"+entry+"</ListVersionsResult>")
			return
		}
		downloads.Add(1)
		assert.Equal(t, "v1", r.URL.Query().Get("versionId"))
		w.Header().Set("X-Amz-Version-Id", "v1")
		_, _ = fmt.Fprint(w, "body")
	}))
	defer server.Close()
	ds := must.Slug("orders")
	factory := func(ctx context.Context, _ model.DataSourceType, _, _ []byte) (connector.Connector, error) {
		return s3.New(transportsecurity.WithPlaintext(ctx), s3.Config{Bucket: "fixture", Prefix: "orders", Region: "us-east-1", Endpoint: server.URL, AllowPrivateHosts: true, ForcePathStyle: true}, s3.Credentials{AccessKeyID: "synthetic", SecretAccessKey: "synthetic"})
	}
	sources := incrementalDataSourceService(t, ds, model.DataSourceTypeS3)
	lookup := sources.FindBySlugFn
	sources.FindBySlugFn = func(ctx context.Context, org, slugID slug.Slug) (*datasourcessvc.DataSource, error) {
		data, err := lookup(ctx, org, slugID)
		data.ReadOnly = true
		return data, err
	}
	svc, err := newTestService(&testutil.FakeQueryRepository{}, sources, nil, factory)
	require.NoError(t, err)
	ctx := transportsecurity.WithPlaintext(t.Context())
	cp := &pipelinerun.IncrementalCheckpointInput{Lookup: pipelinerun.IncrementalCheckpointLookup{CheckpointKind: "cursor", OperationType: "s3", IncrementalCursor: "versions"}}
	stmt := map[string]any{"type": "s3", "operation": "version_changes"}
	org := must.Slug("acme")
	_, first, err := svc.ExecuteInlineIncremental(ctx, org, ds, stmt, nil, cp)
	require.NoError(t, err)
	require.JSONEq(t, `{"record_count":1}`, string(first.DisplayMetadata))
	require.NotContains(t, string(first.ObservedUpperBound), "orders/a")
	cp.LowerBound = first.ObservedUpperBound
	_, again, err := svc.ExecuteInlineIncremental(ctx, org, ds, stmt, nil, cp)
	require.NoError(t, err)
	require.JSONEq(t, `{"record_count":0}`, string(again.DisplayMetadata))
	require.Equal(t, first.ObservedUpperBound, again.ObservedUpperBound)
	changed.Store(true)
	cp.Window = &pipelinerun.IncrementalSourceWindow{}
	cp.UpperBound = first.ObservedUpperBound
	_, stale, err := svc.ExecuteInlineIncremental(ctx, org, ds, stmt, nil, cp)
	require.Error(t, err)
	require.Nil(t, stale)
	cp.Window = nil
	cp.UpperBound = nil
	out, removed, err := svc.ExecuteInlineIncremental(ctx, org, ds, stmt, nil, cp)
	require.NoError(t, err)
	file, ok := out.S3()
	require.True(t, ok)
	require.Equal(t, true, file.Rows[0]["deleted"])
	require.NotEqual(t, first.ObservedUpperBound, removed.ObservedUpperBound)
	require.Equal(t, int32(1), downloads.Load())
}
