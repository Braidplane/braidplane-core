package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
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
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	hubspotcredential "github.com/Braidplane/braidplane-core/service/credentialssvc/provider/hubspot"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	"github.com/Braidplane/braidplane-core/service/worker/producer"
)

func checkDelegatedHubSpotProvider(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, providers credentialssvc.ProviderRegistry,
	schemaJobs producer.DataSourceSchemaImportProducer, queries queriessvc.Service, queryExecutor *queriessvc.ConnectorExecutor,
	request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	ctx := t.Context()
	const sourcePath = "/organizations/first/data-sources/hubspot-provider"
	const marker = "qualified-hubspot-record"
	const scopes = `["oauth","crm.objects.contacts.read","crm.objects.contacts.write","crm.objects.companies.read","crm.objects.custom.read"]`
	pinProposalFixtureDNS(t)
	var providerCalls atomic.Pointer[http.HandlerFunc]
	serveProposalFixtureForHost(t, "api.hubapi.com", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "api.hubapi.com", r.Host)
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/oauth/2026-03/token" {
			r.Body = http.MaxBytesReader(w, r.Body, 4096)
			assert.NoError(t, r.ParseForm())
			if r.Form.Get("grant_type") == "authorization_code" {
				_, _ = fmt.Fprintf(w, `{"access_token":"initial-synthetic-access","refresh_token":"initial-synthetic-refresh","hub_id":910,"expires_in":3600,"scopes":%s}`, scopes)
				return
			}
		}
		handler := providerCalls.Load()
		if handler == nil {
			t.Errorf("unexpected HubSpot request %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		(*handler)(w, r)
	}))
	oauthProvider, err := hubspotcredential.New(hubspotcredential.Config{
		ClientID: "synthetic-hubspot-client", ClientSecret: "synthetic-hubspot-secret", RedirectURI: "https://example.test/return",
	})
	require.NoError(t, err)
	providers["hubspot"] = oauthProvider
	t.Cleanup(func() { delete(providers, "hubspot") })

	logger := slog.New(slog.DiscardHandler)
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	dispatch := make(proposalDispatchFixture, 1)
	broker, err := executionbroker.New(stack.Txm, cipher, dispatch, 10*time.Second, nil, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	*queryExecutor = broker
	t.Cleanup(func() { *queryExecutor = nil })
	service, err := datasourcessvc.New(stack.Txm, stack.Repo, stack.SchemaRepo, nil, stack.Credentials,
		datasourcessvc.NewNoopGitHubAppManager(), datasourcessvc.NewNoopGitLabWebhookManager(), stack.Admission,
		nil, eventtest.NewProducer(nil), schemaJobs, datasourcessvc.ServiceConfig{
			SchemaIntrospectionExecutor: broker,
			ConnectionTestExecutor: datasourcee2e.ConnectionTestExecutorFunc(func(context.Context, datasourcessvc.ConnectionTestRequest) error {
				return nil
			}),
		})
	require.NoError(t, err)
	readOnly := false
	install, err := service.StartProviderDataSourceInstall(ctx, "first", model.ExternalEventActor(), "hubspot", &datasourcessvc.StartProviderDataSourceInstallParams{
		Name: "HubSpot Provider", Slug: "hubspot-provider", Type: model.DataSourceTypeHubSpot, ConfigJSON: []byte("{}"), ReadOnly: &readOnly,
	})
	require.NoError(t, err)
	_, err = service.CompleteProviderOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{
		Provider: "hubspot", State: install.Install.State, Code: "synthetic-code",
	})
	require.NoError(t, err)
	for name, payload := range map[string]string{
		"read":   `{"type":"hubspot","operation":"list","object_type":"contacts","after":"42"}`,
		"custom": `{"type":"hubspot","operation":"list","object_type":"2-12"}`,
		"search": `{"type":"hubspot","operation":"search","object_type":"contacts","query":"synthetic"}`,
		"write":  `{"type":"hubspot","operation":"upsert","object_type":"contacts"}`,
	} {
		data, err := json.Marshal(map[string]string{"statement": payload})
		require.NoError(t, err)
		_, err = queries.Create(ctx, "first", "hubspot-provider", model.SystemEventActor(), &queriessvc.CreateParams{Name: name, Data: data})
		require.NoError(t, err)
	}
	_, err = db.Exec(ctx, `
INSERT INTO roles (organization_id,name,slug) VALUES (10,'HubSpot provider fixture','hubspot-provider-fixture');
INSERT INTO permissions (resource,action) VALUES ('datasources','update'),('queries','execute') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
	WHERE r.organization_id=10 AND r.slug='hubspot-provider-fixture' AND (p.resource,p.action) IN (('datasources','update'),('queries','execute'));
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
	SELECT 10,actor.member_id,actor.api_key_id,r.id,'resource','datasources', ds.id FROM data_sources ds
	JOIN roles r ON r.organization_id=ds.organization_id AND r.slug='hubspot-provider-fixture'
	CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
	WHERE ds.organization_id=10 AND ds.slug='hubspot-provider';
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
	SELECT 10,actor.member_id,actor.api_key_id,r.id,'resource','queries', q.id FROM queries q JOIN data_sources ds ON q.data_source_id=ds.id
	JOIN roles r ON r.organization_id=ds.organization_id AND r.slug='hubspot-provider-fixture'
	CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
	WHERE ds.organization_id=10 AND ds.slug='hubspot-provider';`)
	require.NoError(t, err)
	request(t, http.MethodPost, sourcePath+"/queries/write/execute", issueToken(t, false), "{}", http.StatusForbidden)

	worker := consumer.NewDataSourceSchemaImportWorker(service, logger)
	isolated, err := executionbroker.New(postgres.NewTransactionManager(proposalExecutorPool(t, db)), cipher, dispatch,
		10*time.Second, connector.NewConnector, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, isolated.Close()) })
	for _, tc := range []struct {
		name, query               string
		schema, renew, noDispatch bool
		crm, status               int
	}{
		{name: "schema-refresh", schema: true, crm: 3},
		{name: "schema-expired-between-requests", schema: true, crm: 1},
		{name: "schema-incomplete-provider-response", schema: true, crm: 2},
		{name: "schema-refresh-after-renewal", schema: true, renew: true, crm: 3},
		{name: "read-after-same-account-renewal", query: "read", renew: true, crm: 1, status: http.StatusOK},
		{name: "machine-search", query: "search", crm: 1, status: http.StatusOK},
		{name: "read-expired-after-custom-object-discovery", query: "custom", crm: 1, status: http.StatusForbidden},
		{name: "read-expired-during-renewal", query: "read", renew: true, noDispatch: true, status: http.StatusForbidden},
		{name: "read-renewal-changes-account", query: "read", renew: true, noDispatch: true, status: http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			token := issueToken(t, tc.query == "search")
			var crmCalls, renewals atomic.Int32
			revoke := func() {
				_, err := db.Exec(ctx, "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(token))
				assert.NoError(t, err)
			}
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/oauth/2026-03/token" {
					assert.Equal(t, http.MethodPost, r.Method)
					assert.Equal(t, "refresh_token", r.Form.Get("grant_type"))
					assert.Contains(t, []string{"initial-synthetic-refresh", "rotated-synthetic-refresh"}, r.Form.Get("refresh_token"))
					renewals.Add(1)
					if tc.name == "read-expired-during-renewal" {
						revoke()
					}
					account := 910
					if tc.name == "read-renewal-changes-account" {
						account = 911
					}
					_, _ = fmt.Fprintf(w, `{"access_token":"rotated-synthetic-access","refresh_token":"rotated-synthetic-refresh","hub_id":%d,"expires_in":3600,"scopes":%s}`, account, scopes)
					return
				}
				crmCalls.Add(1)
				if tc.query == "search" {
					assert.Equal(t, http.MethodPost, r.Method)
				} else {
					assert.Equal(t, http.MethodGet, r.Method)
				}
				access := "initial-synthetic-access"
				if !tc.schema || tc.renew {
					access = "rotated-synthetic-access"
				}
				assert.Equal(t, "Bearer "+access, r.Header.Get("Authorization"))
				switch r.URL.Path {
				case "/crm/properties/2026-03/contacts":
					if tc.name == "schema-expired-between-requests" {
						revoke()
					}
					_, _ = w.Write([]byte(`{"results":[{"name":"email","label":"Qualified synthetic field","type":"string"}]}`))
				case "/crm/properties/2026-03/companies":
					if tc.name == "schema-incomplete-provider-response" {
						_, _ = w.Write([]byte(`{"unrecognized":"missing results"}`))
					} else {
						_, _ = w.Write([]byte(`{"results":[]}`))
					}
				case "/crm-object-schemas/2026-03/schemas":
					if tc.query == "custom" {
						revoke()
					}
					_, _ = w.Write([]byte(`{"results":[{"objectTypeId":"2-12","name":"synthetic"}]}`))
				case "/crm/objects/2026-03/contacts":
					assert.Equal(t, "42", r.URL.Query().Get("after"))
					_, _ = fmt.Fprintf(w, `{"results":[{"id":"51","properties":{"firstname":%q}}]}`, marker)
				case "/crm/objects/2026-03/contacts/search":
					var body map[string]any
					assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
					assert.Equal(t, "synthetic", body["query"])
					_, _ = fmt.Fprintf(w, `{"results":[{"id":"51","properties":{"firstname":%q}}]}`, marker)
				default:
					t.Errorf("unexpected CRM request %s", r.URL.Path)
					http.NotFound(w, r)
				}
			})
			providerCalls.Store(&handler)
			t.Cleanup(func() { providerCalls.Store(nil) })
			var previous, current time.Time
			credentialVersion := func() time.Time {
				t.Helper()
				var updated time.Time
				require.NoError(t, db.QueryRow(ctx, `SELECT c.updated_at FROM credentials c JOIN data_sources ds ON ds.credential_id=c.id
					WHERE ds.organization_id=10 AND ds.slug='hubspot-provider'`).Scan(&updated))
				return updated
			}
			previous = credentialVersion()
			if tc.renew {
				_, err := db.Exec(ctx, `UPDATE credential_oauth_grants SET access_token_expires_at=clock_timestamp()-interval '1 minute'
					WHERE credential_id=(SELECT credential_id FROM data_sources WHERE organization_id=10 AND slug='hubspot-provider')`)
				require.NoError(t, err)
			}
			processed := make(chan error, 1)
			if !tc.noDispatch {
				wantKind := "delegated_hubspot_saved_query"
				if tc.schema {
					wantKind = "delegated_hubspot_schema_introspection"
				}
				go func() {
					select {
					case id := <-dispatch:
						if err := waitForFixtureExecution(ctx, db, id.String()); err != nil {
							processed <- err
							return
						}
						var kind string
						if err := db.QueryRow(ctx, "SELECT kind FROM execution_requests WHERE id=$1", id.String()).Scan(&kind); err != nil {
							processed <- err
							return
						}
						assert.Equal(t, wantKind, kind)
						_, err := isolated.Process(ctx, id)
						processed <- err
					case <-ctx.Done():
						processed <- ctx.Err()
					}
				}()
			}
			if tc.schema {
				cache := func() (string, string) {
					t.Helper()
					var data, status string
					require.NoError(t, db.QueryRow(ctx, `SELECT coalesce(sm.schema_data::text,''), ds.schema_import_status
						FROM data_sources ds LEFT JOIN schema_metadata sm ON sm.data_source_id=ds.id
						WHERE ds.organization_id=10 AND ds.slug='hubspot-provider'`).Scan(&data, &status))
					return data, status
				}
				before, _ := cache()
				request(t, http.MethodPost, sourcePath+"/schema", token, "", http.StatusAccepted)
				job := &river.Job[jobs.DataSourceSchemaImportArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
				require.NoError(t, db.QueryRow(ctx, `SELECT j.id,j.args,j.queue FROM river_job j JOIN data_sources d ON j.args->>'attempt_id'=d.schema_import_attempt_id
					WHERE j.kind='data_source_schema_import' AND d.organization_id=10 AND d.slug='hubspot-provider'`).Scan(&job.ID, &job.EncodedArgs, &job.Queue))
				require.Equal(t, jobs.DelegatedDataSourceSchemaImportQueue, job.Queue)
				require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
				require.True(t, job.Args.Delegated && job.Args.Provider != nil && job.Args.Provider.HubSpot)
				err := worker.Work(ctx, job)
				after, status := cache()
				switch tc.name {
				case "schema-refresh", "schema-refresh-after-renewal":
					require.NoError(t, err)
					require.Equal(t, "ready", status)
					require.Contains(t, after, "Qualified synthetic field")
				case "schema-expired-between-requests":
					require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
					require.Equal(t, "failed", status)
					require.Equal(t, before, after)
				default:
					require.NoError(t, err)
					require.Equal(t, "failed", status)
					require.Equal(t, before, after)
				}
			} else {
				history := func() int {
					t.Helper()
					var count int
					require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM query_executions e
						JOIN queries q ON q.id=e.query_id JOIN data_sources ds ON ds.id=q.data_source_id
						WHERE ds.organization_id=10 AND ds.slug='hubspot-provider'`).Scan(&count))
					return count
				}
				before := history()
				body := request(t, http.MethodPost, sourcePath+"/queries/"+tc.query+"/execute", token, "{}", tc.status)
				if tc.status == http.StatusOK {
					require.Contains(t, body, marker)
					require.Equal(t, before+1, history())
				} else {
					require.NotContains(t, body, marker)
					require.Equal(t, before, history())
				}
				require.NotContains(t, body, "rotated-synthetic-access")
			}
			if !tc.noDispatch {
				require.NoError(t, <-processed)
			}
			require.EqualValues(t, tc.crm, crmCalls.Load())
			current = credentialVersion()
			if tc.renew {
				require.EqualValues(t, 1, renewals.Load())
			} else {
				require.Zero(t, renewals.Load())
			}
			if tc.renew && tc.name != "read-renewal-changes-account" {
				require.True(t, current.After(previous), "the same account's rotation must be retained")
			} else {
				require.Equal(t, previous, current)
			}
		})
	}
}
