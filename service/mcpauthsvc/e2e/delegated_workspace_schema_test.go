package e2e

import (
	"context"
	"crypto/tls"
	"encoding/json"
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
	workspace "github.com/Braidplane/braidplane-core/pkg/connector/googleworkspace"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	workspaceoauth "github.com/Braidplane/braidplane-core/service/credentialssvc/provider/googleworkspace"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	"github.com/Braidplane/braidplane-core/service/worker/producer"
)

type workspaceProviderFixture struct {
	control  *executionbroker.Broker
	isolated *executionbroker.Broker
	dispatch proposalDispatchFixture
	provider *atomic.Pointer[http.HandlerFunc]
	service  datasourcessvc.Service
	cipher   crypto.AES256
}

func newWorkspaceProviderFixture(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, providers credentialssvc.ProviderRegistry,
	schemaJobs producer.DataSourceSchemaImportProducer, source slug.Slug,
) workspaceProviderFixture {
	t.Helper()
	ctx := t.Context()
	const scopes = "openid email " + workspace.FileScope
	var dispatchProvider atomic.Pointer[http.HandlerFunc]
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/token" {
			r.Body = http.MaxBytesReader(w, r.Body, 4096)
			assert.NoError(t, r.ParseForm())
			if r.Form.Get("grant_type") == "authorization_code" {
				assert.Equal(t, "oauth2.googleapis.com", r.Host)
				_, _ = fmt.Fprintf(w, `{"access_token":"workspace-initial","refresh_token":"workspace-refresh","expires_in":3600,"token_type":"Bearer","scope":%q}`, scopes)
				return
			}
		}
		if r.URL.Path == "/v1/userinfo" && r.Header.Get("Authorization") == "Bearer workspace-initial" {
			assert.Equal(t, "openidconnect.googleapis.com", r.Host)
			_, _ = fmt.Fprint(w, `{"sub":"workspace-account","email":"fixture@example.test","email_verified":true}`)
			return
		}
		if handler := dispatchProvider.Load(); handler != nil {
			(*handler)(w, r)
			return
		}
		t.Errorf("unexpected Workspace request %s %s", r.Method, r.URL.Path)
		http.NotFound(w, r)
	}))
	t.Cleanup(server.Close)
	previousTransport := http.DefaultTransport
	transport := previousTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	dialer := tls.Dialer{Config: server.Client().Transport.(*http.Transport).TLSClientConfig}
	transport.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		switch addr {
		case "oauth2.googleapis.com:443", "openidconnect.googleapis.com:443", "www.googleapis.com:443",
			"sheets.googleapis.com:443", "docs.googleapis.com:443", "slides.googleapis.com:443":
			return dialer.DialContext(ctx, network, server.Listener.Addr().String())
		default:
			return nil, fmt.Errorf("unexpected Workspace provider destination %q", addr)
		}
	}
	http.DefaultTransport = transport
	t.Cleanup(func() { http.DefaultTransport = previousTransport })

	adapter, err := workspaceoauth.New(workspaceoauth.Config{ClientID: "fixture-client", ClientSecret: "fixture-secret", RedirectURI: "https://example.test/return"})
	require.NoError(t, err)
	providers["google_workspace"] = adapter
	t.Cleanup(func() { delete(providers, "google_workspace") })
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
			ConnectionTestExecutor: datasourcee2e.ConnectionTestExecutorFunc(func(context.Context, datasourcessvc.ConnectionTestRequest) error {
				return nil
			}),
		})
	require.NoError(t, err)
	install, err := service.StartProviderDataSourceInstall(ctx, "first", model.UserEventActor("member"), "google_workspace", &datasourcessvc.StartProviderDataSourceInstallParams{
		Name: "Workspace Provider", Slug: source, Type: model.DataSourceTypeGoogleWorkspace, ConfigJSON: []byte(`{"access_mode":"selected_files"}`),
	})
	require.NoError(t, err)
	install.Install = datasourcee2e.AcceptWorkspaceReview(ctx, t, db, stack.Credentials, credentialssvc.CredentialOwner{OrgSlug: "first", DataSourceSlug: source}, model.UserEventActor("member"), install.Install)
	_, err = service.CompleteProviderOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{
		Actor:    model.UserEventActor("member"),
		Provider: "google_workspace", State: install.Install.State, Code: "fixture-code",
	})
	require.NoError(t, err)
	return workspaceProviderFixture{control: broker, isolated: isolated, dispatch: dispatch, provider: &dispatchProvider, service: service, cipher: cipher}
}

func checkDelegatedWorkspaceSchema(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, providers credentialssvc.ProviderRegistry,
	schemaJobs producer.DataSourceSchemaImportProducer,
	request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	ctx := t.Context()
	const sourcePath = "/organizations/first/data-sources/workspace-provider"
	fixture := newWorkspaceProviderFixture(t, db, stack, providers, schemaJobs, "workspace-provider")
	_, err := db.Exec(ctx, `
INSERT INTO roles (organization_id,name,slug) VALUES (10,'Workspace schema fixture','workspace-schema-fixture');
INSERT INTO permissions (resource,action) VALUES ('datasources','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
    WHERE r.organization_id=10 AND r.slug='workspace-schema-fixture' AND p.resource='datasources' AND p.action='update';
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
    SELECT 10, actor.member_id, actor.api_key_id, r.id, 'resource', 'datasources', ds.id FROM data_sources ds
    JOIN roles r ON r.organization_id=ds.organization_id AND r.slug='workspace-schema-fixture'
    CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
    WHERE ds.organization_id=10 AND ds.slug='workspace-provider';`)
	require.NoError(t, err)
	const selected = `(SELECT credential_id FROM data_sources WHERE organization_id=10 AND slug='workspace-provider')`
	worker := consumer.NewDataSourceSchemaImportWorker(fixture.service, slog.New(slog.DiscardHandler))
	for _, tc := range []struct {
		name                            string
		machine, ready, lost, noHandoff bool
		beforeClaim, restore            string
		pages, exchanges, identities    int32
	}{
		{name: "allowed_current", machine: true, pages: 2, ready: true},
		{name: "revoked_before_worker", lost: true, noHandoff: true},
		{
			name: "changed_config_before_claim", lost: true,
			beforeClaim: `UPDATE data_sources SET config='{}' WHERE organization_id=10 AND slug='workspace-provider'`,
			restore:     `UPDATE data_sources SET config='{"access_mode":"selected_files"}' WHERE organization_id=10 AND slug='workspace-provider'`,
		},
		{
			name: "changed_account_before_claim", lost: true,
			beforeClaim: `UPDATE credential_oauth_grants SET account=account || '{"ID":"other"}'::jsonb WHERE credential_id=` + selected,
			restore:     `UPDATE credential_oauth_grants SET account=account || '{"ID":"workspace-account"}'::jsonb WHERE credential_id=` + selected,
		},
		{
			name: "changed_credential_before_claim", lost: true,
			beforeClaim: `UPDATE credentials SET updated_at=updated_at+interval '1 second' WHERE id=` + selected,
			restore:     `UPDATE credentials SET updated_at=updated_at-interval '1 second' WHERE id=` + selected,
		},
		{
			name: "expired_token_before_claim", lost: true,
			beforeClaim: `UPDATE credential_oauth_grants SET access_token_expires_at=clock_timestamp()-interval '1 minute' WHERE credential_id=` + selected,
			restore:     `UPDATE credential_oauth_grants SET access_token_expires_at=clock_timestamp()+interval '1 hour' WHERE credential_id=` + selected,
		},
		{name: "revoked_between_pages", pages: 1, lost: true},
		{name: "incomplete_second_page", pages: 2},
		{name: "revoked_during_renewal", exchanges: 1, lost: true, noHandoff: true},
		{name: "allowed_after_renewal", pages: 2, exchanges: 1, identities: 1, ready: true},
		// Keep the machine actor authorized while revoking the member's credential.
		{
			name: "consent_membership_lost_before_claim", lost: true, machine: true,
			beforeClaim: `UPDATE credentials SET member_id=NULL, status='revoked', revoked_at=NOW(), updated_at=NOW() WHERE member_id IS NOT NULL AND id=` + selected,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			token := issueToken(t, tc.machine)
			revoke := func() error {
				_, err := db.Exec(ctx, `UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1`, oauthflow.HashState(token))
				return err
			}
			cache := func() (string, string) {
				t.Helper()
				var data, status string
				require.NoError(t, db.QueryRow(ctx, `SELECT coalesce(sm.schema_data::text,''), ds.schema_import_status
FROM data_sources ds LEFT JOIN schema_metadata sm ON sm.data_source_id=ds.id WHERE ds.organization_id=10 AND ds.slug='workspace-provider'`).Scan(&data, &status))
				return data, status
			}
			before, _ := cache()
			var pages, exchanges, identities atomic.Int32
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/token":
					exchanges.Add(1)
					assert.Equal(t, "workspace-refresh", r.Form.Get("refresh_token"))
					if tc.name == "revoked_during_renewal" {
						assert.NoError(t, revoke())
					}
					_, _ = fmt.Fprint(w, `{"access_token":"workspace-renewed","expires_in":3600,"token_type":"Bearer"}`)
				case "/v1/userinfo":
					identities.Add(1)
					assert.Equal(t, "Bearer workspace-renewed", r.Header.Get("Authorization"))
					_, _ = fmt.Fprint(w, `{"sub":"workspace-account","email":"fixture@example.test","email_verified":true}`)
				case "/drive/v3/files":
					assert.Equal(t, "www.googleapis.com", r.Host)
					assert.Equal(t, "trashed=false", r.URL.Query().Get("q"))
					access := "Bearer workspace-initial"
					if tc.exchanges > 0 {
						access = "Bearer workspace-renewed"
					}
					assert.Equal(t, access, r.Header.Get("Authorization"))
					if pages.Add(1) == 1 {
						assert.Empty(t, r.URL.Query().Get("pageToken"))
						if tc.name == "revoked_between_pages" {
							assert.NoError(t, revoke())
						}
						_, _ = fmt.Fprintf(w, `{"nextPageToken":"second-page","files":[{"id":"file_one","name":%q}]}`, tc.name+"-first")
						return
					}
					assert.Equal(t, "second-page", r.URL.Query().Get("pageToken"))
					_, _ = fmt.Fprintf(w, `{"incompleteSearch":%t,"files":[{"id":"file_two","name":%q}]}`, tc.name == "incomplete_second_page", tc.name+"-second")
				default:
					t.Errorf("unexpected provider path %s", r.URL.Path)
					http.NotFound(w, r)
				}
			})
			fixture.provider.Store(&handler)
			defer fixture.provider.Store(nil)
			if tc.exchanges > 0 {
				_, err := db.Exec(ctx, `UPDATE credential_oauth_grants SET access_token_expires_at=clock_timestamp()-interval '1 minute' WHERE credential_id=`+selected)
				require.NoError(t, err)
			}
			request(t, http.MethodPost, sourcePath+"/schema", token, "", http.StatusAccepted)
			job := &river.Job[jobs.DataSourceSchemaImportArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
			require.NoError(t, db.QueryRow(ctx, `SELECT j.id,j.args,j.queue FROM river_job j JOIN data_sources d ON j.args->>'attempt_id'=d.schema_import_attempt_id
WHERE j.kind='data_source_schema_import' AND d.organization_id=10 AND d.slug='workspace-provider'`).Scan(&job.ID, &job.EncodedArgs, &job.Queue))
			require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
			require.Equal(t, jobs.DelegatedDataSourceSchemaImportQueue, job.Queue)
			require.Equal(t, "workspace-account", job.Args.Provider.WorkspaceAccountID)
			if tc.name == "revoked_before_worker" {
				require.NoError(t, revoke())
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
							tag, err := db.Exec(ctx, tc.beforeClaim)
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
				_, restoreErr := db.Exec(ctx, tc.restore)
				require.NoError(t, restoreErr)
			}
			if tc.lost {
				require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
			} else {
				require.NoError(t, err)
			}
			after, status := cache()
			if tc.ready {
				require.Equal(t, "ready", status)
				require.Contains(t, after, tc.name+"-first")
				require.Contains(t, after, tc.name+"-second")
			} else {
				require.Equal(t, "failed", status)
				require.Equal(t, before, after)
			}
			require.Equal(t, tc.pages, pages.Load())
			require.Equal(t, tc.exchanges, exchanges.Load())
			require.Equal(t, tc.identities, identities.Load())
		})
	}
}
