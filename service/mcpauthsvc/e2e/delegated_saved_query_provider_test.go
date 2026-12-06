package e2e

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

func checkDelegatedSavedQueryProvider(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack,
	queryService queriessvc.Service, executor *queriessvc.ConnectorExecutor,
	request func(*testing.T, string, string, string, string, int) string,
	issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	const path = "/organizations/first/data-sources/query-provider/queries/qualified/execute"
	const apiKey = "synthetic-query-key"
	dispatch := make(proposalDispatchFixture, 1)
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	logger := slog.New(slog.DiscardHandler)
	broker, err := executionbroker.New(stack.Txm, cipher, dispatch, 10*time.Second, nil, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	*executor = broker
	t.Cleanup(func() { *executor = nil })
	isolated, err := executionbroker.New(postgres.NewTransactionManager(proposalExecutorPool(t, db)), cipher, dispatch,
		10*time.Second, connector.NewConnector, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, isolated.Close()) })
	sourceService, err := datasourcessvc.New(stack.Txm, stack.Repo, stack.SchemaRepo, nil, stack.Credentials,
		datasourcessvc.NewNoopGitHubAppManager(), datasourcessvc.NewNoopGitLabWebhookManager(), stack.Admission,
		nil, eventtest.NewProducer(nil), datasourcee2e.SchemaImportProducerStub{}, datasourcessvc.ServiceConfig{
			CustomerConfigPolicy: datasourcessvc.CustomerConfigPolicy{AllowPrivateDataSourceHosts: true},
			ConnectionTestExecutor: datasourcee2e.ConnectionTestExecutorFunc(func(context.Context, datasourcessvc.ConnectionTestRequest) error {
				return nil
			}),
		})
	require.NoError(t, err)

	for _, tc := range []struct {
		name        string
		machine     bool
		change      string
		status      int
		first, next int32
	}{
		{name: "authorized user receives saved HTTP read", status: http.StatusOK, first: 1, next: 1},
		{name: "authorized machine receives saved HTTP read", machine: true, status: http.StatusOK, first: 1, next: 1},
		{name: "bounded file response returns metadata", change: "file", status: http.StatusOK, first: 1, next: 1},
		{name: "credential replaced before dispatch", change: "credential", status: http.StatusForbidden},
		{name: "query revised before dispatch", change: "query", status: http.StatusForbidden},
		{name: "query permission removed before dispatch", change: "permission", status: http.StatusForbidden},
		{name: "authorization revoked between requests", machine: true, change: "revoke", status: http.StatusForbidden, first: 1},
		{name: "authorization revoked during the final response", change: "withhold", status: http.StatusForbidden, first: 1, next: 1},
		{name: "partial HTTP result is withheld", change: "partial", status: http.StatusUnprocessableEntity, first: 1, next: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			token := issueToken(t, tc.machine)
			revoke := func() {
				_, err := db.Exec(ctx, "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(token))
				assert.NoError(t, err)
			}
			var first, next atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, http.MethodGet, r.Method)
				assert.Equal(t, "Bearer "+apiKey, r.Header.Get("Authorization"))
				if r.URL.Path == "/first" {
					first.Add(1)
					if tc.change == "revoke" {
						revoke()
					}
					http.Redirect(w, r, "/next", http.StatusFound)
					return
				}
				assert.Equal(t, "/next", r.URL.Path)
				next.Add(1)
				if tc.change == "withhold" {
					revoke()
				}
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Set-Cookie", "synthetic-provider-session")
				if tc.change == "file" {
					w.Header().Set("Content-Type", "application/octet-stream")
					w.Header().Set("Content-Disposition", `attachment; filename="fixture.txt"`)
					_, _ = w.Write([]byte("synthetic-fixture-file"))
					return
				}
				if tc.change == "partial" {
					w.Header().Set("Content-Length", "200")
					_, _ = w.Write([]byte("{"))
					return
				}
				_, _ = w.Write([]byte(`{"marker":"synthetic-qualified-result"}`))
			}))
			t.Cleanup(server.Close)
			transport := http.DefaultTransport
			http.DefaultTransport = server.Client().Transport
			t.Cleanup(func() { http.DefaultTransport = transport })

			config, err := json.Marshal(map[string]any{"base_url": server.URL, "allow_private_hosts": true})
			require.NoError(t, err)
			if tc.change == "" && !tc.machine {
				_, err := sourceService.Create(ctx, "first", model.SystemEventActor(), &datasourcessvc.CreateParams{
					Name: "Query provider", Slug: "query-provider", Type: model.DataSourceTypeHTTP, ConfigJSON: config,
					Credentials: map[string]any{"bearer_token": apiKey},
				})
				require.NoError(t, err)
				for _, spec := range []struct{ slug, method string }{{"qualified", "GET"}, {"other", "GET"}, {"write", "POST"}} {
					statement, err := json.Marshal(map[string]string{"type": "http", "method": spec.method, "path": "/first"})
					require.NoError(t, err)
					data, err := json.Marshal(map[string]string{"statement": string(statement)})
					require.NoError(t, err)
					_, err = queryService.Create(ctx, "first", "query-provider", model.SystemEventActor(),
						&queriessvc.CreateParams{Name: spec.slug, Data: data})
					require.NoError(t, err)
				}
				_, err = db.Exec(ctx, `INSERT INTO roles (id,organization_id,name,slug) VALUES (953,10,'Provider query runner','provider-query-runner');
					INSERT INTO permissions (resource,action) VALUES ('queries','execute') ON CONFLICT DO NOTHING;
					INSERT INTO role_permissions (role_id,permission_id) SELECT 953,id FROM permissions WHERE resource='queries' AND action='execute';
					INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
					SELECT 10, actor.member_id, actor.api_key_id, 953, 'resource','queries', q.id
					FROM queries q JOIN data_sources ds ON q.data_source_id=ds.id
					CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
					WHERE ds.organization_id=10 AND ds.slug='query-provider' AND q.slug IN ('qualified','write')`)
				require.NoError(t, err)
				request(t, http.MethodPost, "/organizations/first/data-sources/query-provider/queries/other/execute", token, "{}", http.StatusForbidden)
				request(t, http.MethodPost, "/organizations/first/data-sources/query-provider/queries/write/execute", token, "{}", http.StatusForbidden)
			} else {
				_, err := db.Exec(ctx, `UPDATE data_sources SET config=$1 WHERE organization_id=10 AND slug='query-provider'`, config)
				require.NoError(t, err)
			}
			history := func() int {
				t.Helper()
				var count int
				require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM query_executions e
					JOIN queries q ON q.id=e.query_id JOIN data_sources ds ON ds.id=q.data_source_id
					WHERE ds.organization_id=10 AND ds.slug='query-provider' AND q.slug='qualified'`).Scan(&count))
				return count
			}
			before := history()
			done := make(chan error, 1)
			go func() {
				select {
				case id := <-dispatch:
					if err := waitForFixtureExecution(ctx, db, id.String()); err != nil {
						done <- err
						return
					}
					var err error
					switch tc.change {
					case "credential":
						_, err = db.Exec(ctx, `UPDATE credentials SET updated_at=clock_timestamp() WHERE id=(
							SELECT credential_id FROM data_sources WHERE organization_id=10 AND slug='query-provider')`)
					case "query":
						_, err = db.Exec(ctx, `UPDATE queries SET updated_at=clock_timestamp() WHERE slug='qualified' AND data_source_id=(
							SELECT id FROM data_sources WHERE organization_id=10 AND slug='query-provider')`)
					case "permission":
						_, err = db.Exec(ctx, "DELETE FROM authorization_scoped_grants WHERE member_id=19 AND role_id=953")
					}
					if err == nil {
						_, err = isolated.Process(ctx, id)
					}
					done <- err
				case <-ctx.Done():
					done <- ctx.Err()
				}
			}()
			response := request(t, http.MethodPost, path, token, "{}", tc.status)
			require.NoError(t, <-done)
			require.Equal(t, tc.first, first.Load())
			require.Equal(t, tc.next, next.Load())
			if tc.change == "permission" {
				_, err := db.Exec(ctx, `INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
					SELECT 10,19,953,'resource','queries',q.id FROM queries q JOIN data_sources ds ON q.data_source_id=ds.id
					WHERE ds.organization_id=10 AND ds.slug='query-provider' AND q.slug='qualified'`)
				require.NoError(t, err)
			}
			require.NotContains(t, response, "synthetic-provider-session")
			if tc.status == http.StatusOK {
				if tc.change == "file" {
					require.Contains(t, response, "fixture.txt")
					require.NotContains(t, response, "synthetic-fixture-file")
				} else {
					require.Contains(t, response, "synthetic-qualified-result")
				}
				require.Equal(t, before+1, history())
			} else {
				require.NotContains(t, response, "synthetic-qualified-result")
				require.NotContains(t, response, apiKey)
				require.Equal(t, before, history())
			}
		})
	}
}

func waitForFixtureExecution(ctx context.Context, db *pgxpool.Pool, id string) error {
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for {
		var exists bool
		if err := db.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM execution_requests WHERE id=$1)", id).Scan(&exists); err != nil || exists {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline.C:
			return xerror.Unexpected().Detail("fixture execution request did not commit within 5 seconds")
		case <-ticker.C:
		}
	}
}
