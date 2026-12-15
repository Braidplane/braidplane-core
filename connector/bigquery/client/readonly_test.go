package client

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/bigquery/v2"

	bq "github.com/Braidplane/braidplane-core/pkg/connector/bigquery"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestNarrowGrantRefusesInsertBeforeDispatch(t *testing.T) {
	ctx := transportsecurity.WithPlaintext(t.Context())
	server := newTestServer(t, func(http.ResponseWriter, *http.Request) { t.Error("a read-only connection attempted a write") })
	client, err := New(ctx, Config{BaseURL: server.URL, AllowPrivateHosts: true}, fixtureOAuthCredential("fixture", bq.ReadOnlyScope))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	_, err = client.InsertRows(ctx, InsertRowsRequest{ProjectID: "fixture", DatasetID: "test", TableID: "orders", Rows: []map[string]any{{"id": 1}}})
	require.ErrorIs(t, err, xerror.Forbidden(xerror.DataSource))
}

func TestFileFailureStopsWithoutCancellationPermission(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		guarded, pending, legacy bool
	}{
		{"consumer", false, false, false},
		{"poll", false, true, false},
		{"guarded consumer", true, false, false},
		{"guarded poll", true, true, false},
		{"legacy full grant in read-only mode", false, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			server := newTestServer(t, func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/cancel") {
					t.Error("read-only export called jobs.cancel")
					http.NotFound(w, r)
					return
				}
				switch calls.Add(1) {
				case 1, 2:
					var req bigquery.QueryRequest
					assert.NoError(t, json.NewDecoder(r.Body).Decode(&req))
					assert.EqualValues(t, 5000, req.MaximumBytesBilled)
					if calls.Load() == 1 {
						assert.True(t, req.DryRun)
						assert.Zero(t, req.JobTimeoutMs)
						_, _ = io.WriteString(w, `{"statementType":"SELECT"}`)
						return
					}
					assert.False(t, req.DryRun)
					assert.Positive(t, req.JobTimeoutMs)
					assert.LessOrEqual(t, req.JobTimeoutMs, int64(3000), "the caller deadline wins over the requested timeout")
					if tc.pending {
						_, _ = io.WriteString(w, `{"jobComplete":false,"jobReference":{"projectId":"fixture","jobId":"q"}}`)
						return
					}
					_, _ = io.WriteString(w, `{"jobComplete":true,"jobReference":{"projectId":"fixture","jobId":"q"},"totalRows":"1","schema":{"fields":[{"name":"id","type":"STRING"}]},"rows":[{"f":[{"v":"id"}]}]}`)
				case 3:
					assert.Equal(t, http.MethodGet, r.Method)
					assert.Equal(t, "/bigquery/v2/projects/fixture/queries/q", r.URL.Path)
					http.Error(w, "fixture failure", http.StatusServiceUnavailable)
				default:
					t.Error("export retried or issued a cleanup call")
				}
			})
			ctx, cancel := context.WithTimeout(transportsecurity.WithPlaintext(t.Context()), 3*time.Second)
			defer cancel()
			scope := bq.ReadOnlyScope
			if tc.legacy {
				scope = bq.FullScope
			}
			client, err := New(ctx, Config{BaseURL: server.URL, AllowPrivateHosts: true}, fixtureOAuthCredential("fixture", scope))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, client.Close()) })
			if tc.guarded {
				ctx = providercall.WithCheck(ctx, func(context.Context) error { return nil })
			}
			err = client.QueryPages(ctx, QueryRequest{ProjectID: "fixture", SQL: "SELECT id", Timeout: time.Minute, ReadOnly: tc.legacy, MaximumBytesBilled: 5000}, func(*QueryResult) error { return io.ErrClosedPipe })
			if tc.pending {
				require.ErrorIs(t, err, xerror.Unavailable(xerror.DataSource))
				require.EqualValues(t, 3, calls.Load())
			} else {
				require.ErrorIs(t, err, io.ErrClosedPipe)
				require.EqualValues(t, 2, calls.Load())
			}
		})
	}
}
