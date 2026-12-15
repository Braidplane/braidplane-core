package e2e

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"log/slog"
	"net"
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
	bq "github.com/Braidplane/braidplane-core/pkg/connector/bigquery"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/googleoauth"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	bigqueryoauth "github.com/Braidplane/braidplane-core/service/credentialssvc/provider/bigquery"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	"github.com/Braidplane/braidplane-core/service/worker/producer"
)

type bigQueryProviderFixture struct {
	control  *executionbroker.Broker
	isolated *executionbroker.Broker
	dispatch proposalDispatchFixture
	provider *atomic.Pointer[http.HandlerFunc]
	service  datasourcessvc.Service
}

func newBigQueryProviderFixture(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, providers credentialssvc.ProviderRegistry,
	schemaJobs producer.DataSourceSchemaImportProducer, prefix, projectConfig string, readOnly bool,
) bigQueryProviderFixture {
	t.Helper()
	ctx := t.Context()
	scope := bq.FullScope
	if readOnly {
		scope = bq.ReadOnlyScope
	}
	pinProposalFixtureDNS(t)
	var dispatchProvider atomic.Pointer[http.HandlerFunc]
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/token" {
			r.Body = http.MaxBytesReader(w, r.Body, 4096)
			assert.NoError(t, r.ParseForm())
			if r.Form.Get("grant_type") == "authorization_code" {
				assert.Equal(t, "oauth2.googleapis.com", r.Host)
				scopes := "openid email " + scope
				access, refresh := "oauth-initial", "fixture-refresh"
				switch r.Form.Get("code") {
				case "read-only-reconnect":
					scopes = "openid email " + bq.ReadOnlyScope
				case "write-grant":
					access = "oauth-write"
				case "other-account":
					access = "oauth-other"
				case "missing-refresh":
					refresh = ""
				case "declined-code":
					w.WriteHeader(http.StatusBadRequest)
					_, _ = fmt.Fprint(w, `{"error":"invalid_grant"}`)
					return
				}
				_, _ = fmt.Fprintf(w, `{"access_token":%q,"refresh_token":%q,"expires_in":3600,"token_type":"Bearer","scope":%q}`, access, refresh, scopes)
				return
			}
		}
		if r.URL.Path == "/v1/userinfo" {
			switch r.Header.Get("Authorization") {
			case "Bearer oauth-initial", "Bearer oauth-write":
				assert.Equal(t, "openidconnect.googleapis.com", r.Host)
				_, _ = fmt.Fprint(w, `{"sub":"bigquery-account","email":"fixture@example.test","email_verified":true}`)
				return
			case "Bearer oauth-other":
				_, _ = fmt.Fprint(w, `{"sub":"another-account","email":"fixture@example.test","email_verified":true}`)
				return
			}
		}
		if handler := dispatchProvider.Load(); handler != nil {
			(*handler)(w, r)
			return
		}
		t.Errorf("unexpected provider request %s %s", r.Method, r.URL.Path)
		http.NotFound(w, r)
	}))
	t.Cleanup(server.Close)
	previousTransport := http.DefaultTransport
	transport := previousTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	dialer := tls.Dialer{Config: server.Client().Transport.(*http.Transport).TLSClientConfig}
	transport.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		switch addr {
		case "oauth2.googleapis.com:443", "openidconnect.googleapis.com:443", "bigquery.googleapis.com:443":
			return dialer.DialContext(ctx, network, server.Listener.Addr().String())
		default:
			return nil, fmt.Errorf("unexpected BigQuery fixture destination %q", addr)
		}
	}
	http.DefaultTransport = transport
	t.Cleanup(func() { http.DefaultTransport = previousTransport })
	adapter, err := bigqueryoauth.New(bigqueryoauth.Config{ClientID: "fixture-client", ClientSecret: "fixture-secret", RedirectURI: "https://example.test/return"})
	require.NoError(t, err)
	providers["bigquery"] = adapter
	t.Cleanup(func() { delete(providers, "bigquery") })
	logger := slog.New(slog.DiscardHandler)
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	dispatch := make(proposalDispatchFixture, 1)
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
			ConnectionTestExecutor:      datasourcee2e.ConnectionTestExecutorFunc(func(context.Context, datasourcessvc.ConnectionTestRequest) error { return nil }),
		})
	require.NoError(t, err)
	install, err := service.StartProviderDataSourceInstall(ctx, "first", model.UserEventActor("member"), "bigquery", &datasourcessvc.StartProviderDataSourceInstallParams{
		Name: "BigQuery OAuth", Slug: slug.Slug(prefix + "-oauth"), Type: model.DataSourceTypeBigQuery, ConfigJSON: []byte(projectConfig), ReadOnly: &readOnly,
	})
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"openid", "email", scope}, install.Install.RequestedScopes)
	completed, err := service.CompleteProviderOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{Actor: model.UserEventActor("member"), Provider: "bigquery", State: install.Install.State, Code: "fixture-code"})
	require.NoError(t, err)
	require.ElementsMatch(t, install.Install.RequestedScopes, completed.Credential.OAuth.Scopes)
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	pkcs8, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	for _, entry := range []struct {
		name, tokenURL string
	}{
		{name: prefix + "-static", tokenURL: "https://oauth2.googleapis.com/token"},
		{name: prefix + "-custom-token", tokenURL: "https://unrelated.example.test/token"},
	} {
		account, err := json.Marshal(map[string]string{
			"client_email": "fixture@saved-project.iam.gserviceaccount.com", "token_uri": entry.tokenURL,
			"private_key": string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: pkcs8})),
		})
		require.NoError(t, err)
		_, err = service.Create(ctx, "first", model.SystemEventActor(), &datasourcessvc.CreateParams{
			Name: entry.name, Slug: slug.Slug(entry.name), Type: model.DataSourceTypeBigQuery, ConfigJSON: []byte(projectConfig),
			Credentials: map[string]any{"service_account_json": string(account)},
		})
		require.NoError(t, err)
	}
	return bigQueryProviderFixture{control: broker, isolated: isolated, dispatch: dispatch, provider: &dispatchProvider, service: service}
}

func checkBigQueryGrantTransition(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, providers credentialssvc.ProviderRegistry, schemaJobs producer.DataSourceSchemaImportProducer) {
	t.Helper()
	const source = "bigquery-modes-oauth"
	ctx := t.Context()
	actor := model.UserEventActor("member")
	fixture := newBigQueryProviderFixture(t, db, stack, providers, schemaJobs, "bigquery-modes", `{"project_id":"saved-project"}`, false)
	current, err := fixture.service.Update(ctx, "first", source, actor, &datasourcessvc.UpdateParams{ReadOnlySet: true, ReadOnly: true})
	require.NoError(t, err)
	require.True(t, current.ReadOnly)
	require.Equal(t, bq.FullScope, bq.GrantScope(current.Credential.OAuth.Scopes))

	// Changing the local mode blocks writes immediately. Only a successful
	// reconnect can replace the existing full Google permission.
	owner := credentialssvc.CredentialOwner{Kind: credentialssvc.CredentialOwnerKindDataSource, OrgSlug: "first", DataSourceSlug: source}
	complete := func(install credentialssvc.ProviderConnectorInstall, code string) error {
		t.Helper()
		require.ElementsMatch(t, []string{"openid", "email", bq.ReadOnlyScope}, install.RequestedScopes)
		_, err := fixture.service.CompleteProviderOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{
			Actor: actor, Provider: "bigquery", State: install.State, Code: code,
		})
		return err
	}
	reconnect, err := stack.Credentials.StartOAuthInstall(ctx, credentialssvc.StartOAuthInstallParams{
		Owner: owner, Provider: "bigquery", Intent: credentialssvc.OAuthInstallIntentRotate,
		IncludeWriteScopes: !current.ReadOnly, Actor: actor,
	})
	require.NoError(t, err)
	require.ErrorIs(t, complete(reconnect, "fixture-code"), googleoauth.ErrScopeMismatch)
	saved, err := fixture.service.FindBySlug(ctx, "first", source)
	require.NoError(t, err)
	require.Equal(t, current.Credential.Slug, saved.Credential.Slug)
	require.Equal(t, bq.FullScope, bq.GrantScope(saved.Credential.OAuth.Scopes))
	require.True(t, saved.ReadOnly)

	// Rotation copies the old scopes as input. The saved source mode must win.
	rotation, err := stack.Credentials.Rotate(ctx, credentialssvc.RotateParams{
		Owner: owner, IncludeWriteScopes: !saved.ReadOnly, Actor: actor,
	})
	require.NoError(t, err)
	require.NoError(t, complete(rotation, "read-only-reconnect"))
	saved, err = fixture.service.FindBySlug(ctx, "first", source)
	require.NoError(t, err)
	require.Equal(t, bq.ReadOnlyScope, bq.GrantScope(saved.Credential.OAuth.Scopes))
	require.True(t, saved.ReadOnly)
	_, err = fixture.service.Update(ctx, "first", source, actor, &datasourcessvc.UpdateParams{ReadOnlySet: true, ReadOnly: false})
	require.ErrorIs(t, err, datasourcessvc.ErrDataSourceReadOnly)
	checkBigQueryWriteConsent(t, stack, fixture, owner, saved)
}

func checkDelegatedBigQuerySchema(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, providers credentialssvc.ProviderRegistry,
	schemaJobs producer.DataSourceSchemaImportProducer,
	request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	ctx := t.Context()
	const projectConfig = `{"project_id":"saved-project"}`
	const datasetList = "/bigquery/v2/projects/saved-project/datasets"
	const tableList = datasetList + "/analytics/tables"
	const tableMetadata = tableList + "/orders"
	const marker = "qualified_order_id"
	fixture := newBigQueryProviderFixture(t, db, stack, providers, schemaJobs, "bigquery", projectConfig, true)
	_, err := db.Exec(ctx, `
INSERT INTO roles (organization_id,name,slug) VALUES (10,'BigQuery schema fixture','bigquery-schema-fixture');
INSERT INTO permissions (resource,action) VALUES ('datasources','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
    WHERE r.organization_id=10 AND r.slug='bigquery-schema-fixture' AND p.resource='datasources' AND p.action='update';
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
    SELECT 10, actor.member_id, actor.api_key_id, r.id, 'resource', 'datasources', ds.id FROM data_sources ds
    JOIN roles r ON r.organization_id=ds.organization_id AND r.slug='bigquery-schema-fixture'
    CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
    WHERE ds.organization_id=10 AND ds.slug IN ('bigquery-oauth','bigquery-static','bigquery-custom-token');`)
	require.NoError(t, err)
	const credential = `(SELECT credential_id FROM data_sources WHERE organization_id=10 AND slug=$1)`
	worker := consumer.NewDataSourceSchemaImportWorker(fixture.service, slog.New(slog.DiscardHandler))
	for _, tc := range []struct {
		name, source, beforeClaim, restore, subject string
		machine, ready, lost, renew, noHandoff      bool
		revokeAt                                    int
		routes                                      []string
	}{
		{name: "allowed_machine_oauth", machine: true, ready: true, routes: []string{datasetList, datasetList, tableList, tableMetadata}},
		{name: "allowed_current_oauth", ready: true, routes: []string{datasetList, datasetList, tableList, tableMetadata}},
		{name: "allowed_service_account", source: "bigquery-static", ready: true, machine: true, routes: []string{"/token", datasetList, datasetList, tableList, tableMetadata}},
		{name: "service_account_revoked_after_exchange", source: "bigquery-static", lost: true, revokeAt: 1, routes: []string{"/token"}},
		{name: "custom_token_uri_refused", source: "bigquery-custom-token"},
		{
			name: "write_mode_with_narrow_grant_before_claim", lost: true,
			beforeClaim: `UPDATE data_sources SET read_only=false WHERE organization_id=10 AND slug=$1`,
			restore:     `UPDATE data_sources SET read_only=true WHERE organization_id=10 AND slug=$1`,
		},
		{
			name: "changed_project_before_claim", lost: true,
			beforeClaim: `UPDATE data_sources SET config='{"project_id":"other-project"}' WHERE organization_id=10 AND slug=$1`,
			restore:     `UPDATE data_sources SET config='` + projectConfig + `' WHERE organization_id=10 AND slug=$1`,
		},
		{
			name: "changed_credential_before_claim", lost: true,
			beforeClaim: `UPDATE credentials SET updated_at=updated_at+interval '1 second' WHERE id=` + credential,
			restore:     `UPDATE credentials SET updated_at=updated_at-interval '1 second' WHERE id=` + credential,
		},
		{
			name: "changed_account_before_claim", lost: true,
			beforeClaim: `UPDATE credential_oauth_grants SET account=account || '{"ID":"other"}'::jsonb WHERE credential_id=` + credential,
			restore:     `UPDATE credential_oauth_grants SET account=account || '{"ID":"bigquery-account"}'::jsonb WHERE credential_id=` + credential,
		},
		{name: "revoked_before_dataset_page", lost: true, revokeAt: 1, routes: []string{datasetList}},
		{name: "revoked_before_table_metadata", lost: true, revokeAt: 3, routes: []string{datasetList, datasetList, tableList}},
		{name: "foreign_dataset", routes: []string{datasetList}},
		{name: "foreign_table", routes: []string{datasetList, datasetList, tableList}},
		{name: "partial_catalog", routes: []string{datasetList, datasetList, tableList}},
		{name: "revoked_during_renewal", lost: true, renew: true, noHandoff: true, revokeAt: 1, routes: []string{"/token"}},
		{name: "different_renewed_account", renew: true, noHandoff: true, subject: "different-account", routes: []string{"/token", "/v1/userinfo"}},
		{name: "allowed_after_renewal", renew: true, ready: true, routes: []string{"/token", "/v1/userinfo", datasetList, datasetList, tableList, tableMetadata}},
		// Keep the machine actor authorized while revoking the member's credential.
		{
			name: "consent_membership_lost_before_claim", lost: true, machine: true,
			beforeClaim: `UPDATE credentials SET member_id=NULL, status='revoked', revoked_at=NOW(), updated_at=NOW() WHERE member_id IS NOT NULL AND id=` + credential,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			source := tc.source
			if source == "" {
				source = "bigquery-oauth"
			}
			token := issueToken(t, tc.machine)
			cache := func() (string, string) {
				t.Helper()
				var data, status string
				require.NoError(t, db.QueryRow(ctx, `SELECT coalesce(sm.schema_data::text,''), ds.schema_import_status
FROM data_sources ds LEFT JOIN schema_metadata sm ON sm.data_source_id=ds.id WHERE ds.organization_id=10 AND ds.slug=$1`, source).Scan(&data, &status))
				return data, status
			}
			before, _ := cache()
			var calls atomic.Int32
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				call := int(calls.Add(1))
				if call > len(tc.routes) {
					t.Errorf("unexpected BigQuery call %d to %s", call, r.URL.Path)
					http.NotFound(w, r)
					return
				}
				assert.Equal(t, tc.routes[call-1], r.URL.Path)
				if tc.revokeAt == call {
					_, err := db.Exec(ctx, `UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1`, oauthflow.HashState(token))
					assert.NoError(t, err)
				}
				access := "oauth-initial"
				if tc.renew {
					access = "oauth-renewed"
				} else if source == "bigquery-static" {
					access = "service-account-access"
				}
				switch r.URL.Path {
				case "/token":
					assert.Equal(t, http.MethodPost, r.Method)
					assert.Equal(t, "oauth2.googleapis.com", r.Host)
					if tc.renew {
						assert.Equal(t, "refresh_token", r.Form.Get("grant_type"))
						assert.Equal(t, "fixture-refresh", r.Form.Get("refresh_token"))
					} else {
						assert.Equal(t, "urn:ietf:params:oauth:grant-type:jwt-bearer", r.Form.Get("grant_type"))
						assert.NotEmpty(t, r.Form.Get("assertion"))
					}
					_, _ = fmt.Fprintf(w, `{"access_token":%q,"expires_in":3600,"token_type":"Bearer"}`, access)
				case "/v1/userinfo":
					assert.Equal(t, "openidconnect.googleapis.com", r.Host)
					assert.Equal(t, "Bearer "+access, r.Header.Get("Authorization"))
					subject := tc.subject
					if subject == "" {
						subject = "bigquery-account"
					}
					_, _ = fmt.Fprintf(w, `{"sub":%q,"email":"fixture@example.test","email_verified":true}`, subject)
				default:
					assert.Equal(t, "bigquery.googleapis.com", r.Host)
					assert.Equal(t, http.MethodGet, r.Method)
					assert.Equal(t, "Bearer "+access, r.Header.Get("Authorization"))
					switch r.URL.Path {
					case datasetList:
						if call == 1 || tc.routes[call-2] != datasetList {
							assert.Empty(t, r.URL.Query().Get("pageToken"))
							if tc.name == "foreign_dataset" {
								_, _ = fmt.Fprint(w, `{"datasets":[{"datasetReference":{"projectId":"outside","datasetId":"analytics"}}]}`)
							} else {
								_, _ = fmt.Fprint(w, `{"nextPageToken":"second-page","datasets":[]}`)
							}
							return
						}
						assert.Equal(t, "second-page", r.URL.Query().Get("pageToken"))
						_, _ = fmt.Fprint(w, `{"datasets":[{"datasetReference":{"projectId":"saved-project","datasetId":"analytics"}}]}`)
					case tableList:
						dataset := "analytics"
						if tc.name == "foreign_table" {
							dataset = "outside"
						}
						if tc.name == "partial_catalog" {
							w.WriteHeader(http.StatusPartialContent)
						}
						_, _ = fmt.Fprintf(w, `{"tables":[{"tableReference":{"projectId":"saved-project","datasetId":%q,"tableId":"orders"}}]}`, dataset)
					case tableMetadata:
						_, _ = fmt.Fprintf(w, `{"tableReference":{"projectId":"saved-project","datasetId":"analytics","tableId":"orders"},"type":"TABLE","schema":{"fields":[{"name":%q,"type":"STRING"}]}}`, marker)
					default:
						t.Errorf("unexpected BigQuery path %s", r.URL.Path)
						http.NotFound(w, r)
					}
				}
			})
			fixture.provider.Store(&handler)
			defer fixture.provider.Store(nil)
			if tc.renew {
				_, err := db.Exec(ctx, `UPDATE credential_oauth_grants SET access_token_expires_at=clock_timestamp()-interval '1 minute' WHERE credential_id=`+credential, source)
				require.NoError(t, err)
			}
			request(t, http.MethodPost, "/organizations/first/data-sources/"+source+"/schema", token, "", http.StatusAccepted)
			job := &river.Job[jobs.DataSourceSchemaImportArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
			require.NoError(t, db.QueryRow(ctx, `SELECT j.id,j.args,j.queue FROM river_job j JOIN data_sources d ON j.args->>'attempt_id'=d.schema_import_attempt_id
WHERE j.kind='data_source_schema_import' AND d.organization_id=10 AND d.slug=$1`, source).Scan(&job.ID, &job.EncodedArgs, &job.Queue))
			require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
			require.Equal(t, jobs.DelegatedDataSourceSchemaImportQueue, job.Queue)
			if source == "bigquery-oauth" {
				require.Equal(t, "bigquery-account", job.Args.Provider.BigQueryAccountID)
			} else {
				require.Empty(t, job.Args.Provider.BigQueryAccountID)
			}
			processed := make(chan error, 1)
			if !tc.noHandoff {
				go func() {
					select {
					case id := <-fixture.dispatch:
						if err := waitForFixtureExecution(ctx, db, id.String()); err != nil {
							processed <- err
							return
						}
						if tc.beforeClaim != "" {
							tag, err := db.Exec(ctx, tc.beforeClaim, source)
							if err == nil && tag.RowsAffected() != 1 {
								err = fmt.Errorf("expected one pre-claim change, got %d", tag.RowsAffected())
							}
							if err != nil {
								processed <- err
								return
							}
						}
						_, err := fixture.isolated.Process(ctx, id)
						processed <- err
					case <-ctx.Done():
						processed <- ctx.Err()
					}
				}()
			}
			err := worker.Work(ctx, job)
			if !tc.noHandoff {
				require.NoError(t, <-processed)
			}
			if tc.restore != "" {
				_, restoreErr := db.Exec(ctx, tc.restore, source)
				require.NoError(t, restoreErr)
			}
			if tc.lost {
				require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
			} else {
				require.NoError(t, err)
			}
			after, status := cache()
			switch {
			case tc.ready:
				require.Equal(t, "ready", status)
				require.Contains(t, after, "analytics.orders")
				require.Contains(t, after, marker)
			case tc.name == "changed_project_before_claim" || tc.name == "write_mode_with_narrow_grant_before_claim":
				require.Empty(t, after)
				require.Equal(t, "not_imported", status)
			default:
				require.Equal(t, "failed", status)
				require.Equal(t, before, after)
			}
			require.EqualValues(t, len(tc.routes), calls.Load())
		})
	}
}
