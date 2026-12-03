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
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	"github.com/Braidplane/braidplane-core/service/worker/producer"
)

func checkDelegatedSchemaProviderCalls(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack,
	schemaJobs producer.DataSourceSchemaImportProducer,
	request func(*testing.T, string, string, string, string, int) string,
	issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	const path = "/organizations/first/data-sources/schema-provider/schema"
	const apiKey = "synthetic-schema-key"
	dispatch := make(proposalDispatchFixture, 1)
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	logger := slog.New(slog.DiscardHandler)
	broker, err := executionbroker.New(stack.Txm, cipher, dispatch, 10*time.Second, nil, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	isolated, err := executionbroker.New(postgres.NewTransactionManager(proposalExecutorPool(t, db)), cipher, dispatch,
		10*time.Second, connector.NewConnector, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, isolated.Close()) })
	service, err := datasourcessvc.New(stack.Txm, stack.Repo, stack.SchemaRepo, nil, stack.Credentials,
		datasourcessvc.NewNoopGitHubAppManager(), datasourcessvc.NewNoopGitLabWebhookManager(), stack.Admission,
		nil, eventtest.NewProducer(nil), schemaJobs, datasourcessvc.ServiceConfig{
			SchemaIntrospectionExecutor: broker,
			CustomerConfigPolicy:        datasourcessvc.CustomerConfigPolicy{AllowPrivateDataSourceHosts: true},
			ConnectionTestExecutor: datasourcee2e.ConnectionTestExecutorFunc(func(context.Context, datasourcessvc.ConnectionTestRequest) error {
				return nil
			}),
		})
	require.NoError(t, err)
	worker := consumer.NewDataSourceSchemaImportWorker(service, logger)

	for _, tc := range []struct {
		name        string
		machine     bool
		change      string
		first, next int32
	}{
		{name: "user allows configured redirect", first: 1, next: 1},
		{name: "machine allows configured redirect", machine: true, first: 1, next: 1},
		{name: "changed configuration before credential release", change: "config"},
		{name: "changed credential after handoff", change: "credential"},
		{name: "changed saved request after handoff", change: "request"},
		{name: "revoked access after handoff", change: "revoke"},
		{name: "revoked access between requests", machine: true, change: "redirect", first: 1},
		{name: "truncated provider result leaves the old cache", change: "partial", first: 1, next: 1},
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
				assert.Equal(t, "Bearer "+apiKey, r.Header.Get("Authorization"))
				if r.URL.Path == "/first" {
					first.Add(1)
					if tc.change == "redirect" {
						revoke()
					}
					http.Redirect(w, r, "/next", http.StatusFound)
					return
				}
				assert.Equal(t, "/next", r.URL.Path)
				next.Add(1)
				w.Header().Set("Content-Type", "application/json")
				if tc.change == "partial" {
					w.Header().Set("Content-Length", "200")
					_, _ = w.Write([]byte("{"))
					return
				}
				_, _ = w.Write([]byte(`{"openapi":"3.0.0","info":{"title":"Synthetic","version":"1"},"paths":{"/qualified":{"get":{"responses":{"200":{"description":"OK"}}}}}}`))
			}))
			t.Cleanup(server.Close)
			transport := http.DefaultTransport
			http.DefaultTransport = server.Client().Transport
			t.Cleanup(func() { http.DefaultTransport = transport })

			config, err := json.Marshal(map[string]any{"base_url": server.URL, "openapi_url": server.URL + "/first", "allow_private_hosts": true})
			require.NoError(t, err)
			if tc.change == "" && !tc.machine {
				_, err = service.Create(ctx, "first", model.SystemEventActor(), &datasourcessvc.CreateParams{
					Name: "Schema provider", Slug: "schema-provider", Type: model.DataSourceTypeHTTP, ConfigJSON: config,
					Credentials: map[string]any{"bearer_token": apiKey},
				})
				require.NoError(t, err)
				_, err = db.Exec(ctx, `INSERT INTO roles (id,organization_id,name,slug) VALUES (952,10,'Provider schema writer','provider-schema-writer');
					INSERT INTO permissions (resource,action) VALUES ('datasources','update') ON CONFLICT DO NOTHING;
					INSERT INTO role_permissions (role_id,permission_id) SELECT 952,id FROM permissions WHERE resource='datasources' AND action='update';
					INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
					SELECT 10, actor.member_id, actor.api_key_id, 952, 'resource','datasources', ds.id
					FROM data_sources ds CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
					WHERE ds.organization_id=10 AND ds.slug='schema-provider'`)
			} else {
				_, err = db.Exec(ctx, `UPDATE data_sources SET config=$1 WHERE organization_id=10 AND slug='schema-provider'`, config)
			}
			require.NoError(t, err)
			request(t, http.MethodPost, path, token, "", http.StatusAccepted)
			job := &river.Job[jobs.DataSourceSchemaImportArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
			require.NoError(t, db.QueryRow(ctx, `
				SELECT j.id,j.args,j.queue FROM river_job j JOIN data_sources d ON j.args->>'attempt_id'=d.schema_import_attempt_id
				WHERE j.kind='data_source_schema_import' AND d.organization_id=10 AND d.slug='schema-provider'`).Scan(&job.ID, &job.EncodedArgs, &job.Queue))
			require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
			require.NotNil(t, job.Args.Provider)
			require.NotContains(t, string(job.EncodedArgs), apiKey)
			readCache := func() (string, string, string) {
				t.Helper()
				var cache, status, code string
				require.NoError(t, db.QueryRow(ctx, `SELECT coalesce(sm.schema_data::text,''), ds.schema_import_status, coalesce(ds.schema_import_error_code,'')
					FROM data_sources ds LEFT JOIN schema_metadata sm ON sm.data_source_id=ds.id
					WHERE ds.organization_id=10 AND ds.slug='schema-provider'`).Scan(&cache, &status, &code))
				return cache, status, code
			}
			cacheBefore, _, _ := readCache()
			credentialReleases := func() int {
				t.Helper()
				var count int
				require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM events
					WHERE organization_id=10 AND entity_slug='schema-provider'
					  AND metadata->>'operation'='runtime' AND metadata->>'outcome'='released'`).Scan(&count))
				return count
			}
			releasesBefore := credentialReleases()
			if tc.change == "config" {
				_, err = db.Exec(ctx, `UPDATE data_sources SET config=jsonb_set(config,'{openapi_url}','"https://substitute.example.test"')
					WHERE organization_id=10 AND slug='schema-provider'`)
				require.NoError(t, err)
			}
			done := make(chan error, 1)
			go func() { done <- worker.Work(ctx, job) }()
			var workErr error
			select {
			case id := <-dispatch:
				require.Eventually(t, func() bool {
					var exists bool
					err := db.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM execution_requests WHERE id=$1)", id).Scan(&exists)
					return err == nil && exists
				}, time.Second, 5*time.Millisecond)
				switch tc.change {
				case "credential":
					_, err = db.Exec(ctx, `UPDATE credentials SET updated_at=clock_timestamp() WHERE id=(
						SELECT credential_id FROM data_sources WHERE organization_id=10 AND slug='schema-provider')`)
					require.NoError(t, err)
				case "request":
					_, err = db.Exec(ctx, "UPDATE river_job SET args=args || '{\"changed\":true}' WHERE id=$1", job.ID)
					require.NoError(t, err)
				case "revoke":
					revoke()
				}
				_, err = isolated.Process(ctx, id)
				require.NoError(t, err)
				workErr = <-done
			case workErr = <-done:
				require.Equal(t, "config", tc.change)
			case <-ctx.Done():
				t.Fatal("schema worker did not submit or finish")
			}
			require.Equal(t, tc.first, first.Load())
			require.Equal(t, tc.next, next.Load())
			if tc.change == "config" {
				require.Equal(t, releasesBefore, credentialReleases())
			} else {
				require.Equal(t, releasesBefore+1, credentialReleases())
			}
			cache, status, code := readCache()
			switch tc.change {
			case "":
				require.NoError(t, workErr)
				require.Equal(t, "ready", status)
				require.Contains(t, cache, "/qualified")
			case "partial":
				require.NoError(t, workErr)
				require.Equal(t, "failed", status)
				require.Equal(t, cacheBefore, cache)
			default:
				require.ErrorIs(t, workErr, authorization.ErrQueuedAuthorityLost)
				require.ErrorAs(t, workErr, new(*river.JobCancelError))
				require.Equal(t, "failed", status)
				require.Equal(t, authorization.ErrQueuedAuthorityLost.Code(), code)
				require.Equal(t, cacheBefore, cache)
			}
		})
	}
}
