package e2e

import (
	"context"
	"log/slog"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/postgres/projects"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	gitlabcredential "github.com/Braidplane/braidplane-core/service/credentialssvc/provider/gitlab"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

func checkDelegatedGitLabProposalRefresh(t *testing.T, db *pgxpool.Pool, lifecycle *pipelinesvc.ProposalLifecycle,
	enqueue func(*testing.T) (string, *river.Job[jobs.PipelineGitRefreshProposalArgs]),
) {
	t.Helper()
	pinProposalFixtureDNS(t)
	t.Cleanup(func() {
		_, err := db.Exec(context.Background(), `UPDATE projects SET pipeline_backend_data_source_id=946,
            pipeline_backend_repo='github.com/synthetic/pipelines' WHERE id=11`)
		require.NoError(t, err)
	})
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	logger := slog.New(slog.DiscardHandler)
	dispatch := make(proposalDispatchFixture, 1)
	broker, err := executionbroker.New(postgres.NewTransactionManager(db), cipher, dispatch, 15*time.Second, nil, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	isolated, err := executionbroker.New(postgres.NewTransactionManager(proposalExecutorPool(t, db)), cipher, dispatch, 15*time.Second, connector.NewConnector, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, isolated.Close()) })

	for index, tc := range []struct {
		name         string
		lookups, mrs int32
	}{
		{name: "allowed", lookups: 1, mrs: 1},
		{name: "revoked during renewal"},
		{name: "revoked between project and merge request", lookups: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			var renewals, lookups, mrs atomic.Int32
			var token string
			revoke := func() {
				_, err := db.Exec(ctx, `UPDATE mcp_oauth_grants SET revoked_at=clock_timestamp()
                    WHERE grant_id=(SELECT grant_id FROM mcp_oauth_credentials WHERE credential_hash=$1)`, oauthflow.HashState(token))
				assert.NoError(t, err)
			}
			serveProposalFixtureForHost(t, "gitlab.com", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "gitlab.com", r.Host)
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/oauth/token":
					assert.Equal(t, http.MethodPost, r.Method)
					r.Body = http.MaxBytesReader(w, r.Body, 4096)
					assert.NoError(t, r.ParseForm())
					if r.Form.Get("grant_type") == "authorization_code" {
						_, _ = w.Write([]byte(`{"access_token":"initial-access","refresh_token":"initial-refresh","expires_in":3600,"scope":"read_user read_api read_repository"}`))
						return
					}
					renewals.Add(1)
					assert.Equal(t, "refresh_token", r.Form.Get("grant_type"))
					expected := "rotated-refresh"
					if index == 0 {
						expected = "initial-refresh"
					}
					assert.Equal(t, expected, r.Form.Get("refresh_token"))
					if tc.name == "revoked during renewal" {
						revoke()
					}
					_, _ = w.Write([]byte(`{"access_token":"rotated-access","refresh_token":"rotated-refresh","expires_in":3600,"scope":"read_user read_api read_repository"}`))
				case "/api/v4/user":
					assert.Equal(t, "Bearer initial-access", r.Header.Get("Authorization"))
					_, _ = w.Write([]byte(`{"id":36,"name":"Synthetic Account","username":"synthetic"}`))
				case "/api/v4/projects/42":
					lookups.Add(1)
					assert.Equal(t, "Bearer rotated-access", r.Header.Get("Authorization"))
					if tc.name == "revoked between project and merge request" {
						revoke()
					}
					_, _ = w.Write([]byte(`{"id":42,"name":"pipelines","path_with_namespace":"synthetic/pipelines","web_url":"https://gitlab.com/synthetic/pipelines","http_url_to_repo":"https://gitlab.com/synthetic/pipelines.git","default_branch":"main"}`))
				case "/api/v4/projects/42/merge_requests/7":
					mrs.Add(1)
					assert.Equal(t, http.MethodGet, r.Method)
					assert.Equal(t, "Bearer rotated-access", r.Header.Get("Authorization"))
					_, _ = w.Write([]byte(`{"iid":7,"state":"merged","sha":"new-head","source_branch":"bp/refresh","target_project_id":42,"web_url":"https://gitlab.com/synthetic/pipelines/-/merge_requests/7"}`))
				default:
					t.Errorf("unexpected GitLab request %s", r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			provider, err := gitlabcredential.New(gitlabcredential.Config{
				ClientID: "synthetic-client", ClientSecret: "synthetic-client-secret", RedirectURI: "https://example.test/return", BaseURL: "https://gitlab.com",
			})
			require.NoError(t, err)
			stack := datasourcee2e.NewStack(t, db, credentialssvc.ProviderRegistry{"gitlab": provider})
			if index == 0 {
				seedGitLabProposalRepository(t, stack, false)
			}
			_, err = db.Exec(ctx, `UPDATE credential_oauth_grants grant_row SET access_token_expires_at=clock_timestamp()-interval '1 minute'
                FROM organization_gitlab_connections con WHERE con.organization_id=10 AND grant_row.credential_id=con.credential_id`)
			require.NoError(t, err)
			var job *river.Job[jobs.PipelineGitRefreshProposalArgs]
			token, job = enqueue(t)
			source := stack.ServiceWithConfig(t, datasourcee2e.ServiceConfig{})
			remote, err := pipelinegit.NewRemoteProposalExecutor(source, broker)
			require.NoError(t, err)
			files, err := pipelinegit.NewRemoteFileExecutor(source, broker)
			require.NoError(t, err)
			adapter, err := consumer.NewPipelineGitExecutor(files, remote)
			require.NoError(t, err)
			worker := consumer.NewPipelineGitRefreshProposalWorker(adapter, lifecycle, lifecycle, logger)
			done := make(chan error, 1)
			go func() { done <- worker.Work(ctx, job) }()
			var workErr error
			select {
			case id := <-dispatch:
				require.Eventually(t, func() bool {
					var committed bool
					err := db.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM execution_requests WHERE id=$1)", id).Scan(&committed)
					return err == nil && committed
				}, 5*time.Second, 10*time.Millisecond)
				_, err := isolated.Process(ctx, id)
				require.NoError(t, err)
				workErr = <-done
			case workErr = <-done:
			case <-ctx.Done():
				t.Fatal("proposal refresh did not submit or finish")
			}
			expected := "open"
			if tc.mrs == 1 {
				require.NoError(t, workErr)
				expected = "merged"
			} else {
				require.ErrorIs(t, workErr, authorization.ErrQueuedAuthorityLost)
			}
			require.EqualValues(t, 1, renewals.Load())
			require.Equal(t, tc.lookups, lookups.Load())
			require.Equal(t, tc.mrs, mrs.Load())
			var state string
			var renewed bool
			require.NoError(t, db.QueryRow(ctx, `SELECT proposal_state FROM pipeline_drafts WHERE organization_id=10 AND pipeline_slug='queued-proposal'`).Scan(&state))
			require.Equal(t, expected, state)
			require.NoError(t, db.QueryRow(ctx, `SELECT grant_row.access_token_expires_at > clock_timestamp() AND grant_row.refresh_claim_id IS NULL
                FROM organization_gitlab_connections con JOIN credential_oauth_grants grant_row ON grant_row.credential_id=con.credential_id WHERE con.organization_id=10`).Scan(&renewed))
			require.True(t, renewed)
		})
	}
}

func seedGitLabProposalRepository(t *testing.T, stack *datasourcee2e.Stack, includeWriteScopes bool) {
	t.Helper()
	ctx := t.Context()
	owner := credentialssvc.CredentialOwner{Kind: credentialssvc.CredentialOwnerKindOrganizationGitLab, OrgSlug: "first"}
	_, err := stack.Credentials.CreateOrganizationGitLabConnection(ctx, credentialssvc.CreateOrganizationGitLabConnectionParams{OrganizationSlug: "first", Provider: "gitlab"})
	require.NoError(t, err)
	install, err := stack.Credentials.StartOAuthInstall(ctx, credentialssvc.StartOAuthInstallParams{Owner: owner, Provider: "gitlab", Intent: credentialssvc.OAuthInstallIntentCreate, IncludeWriteScopes: includeWriteScopes})
	require.NoError(t, err)
	_, err = stack.Credentials.CompleteOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{Provider: "gitlab", State: install.State, Code: "synthetic-code"})
	require.NoError(t, err)
	_, err = stack.Pool.Exec(ctx, `INSERT INTO data_sources (organization_id,credential_id,name,slug,type,is_active,config,organization_gitlab_connection_id)
        SELECT 10,credential_id,'Synthetic GitLab','proposal-gitlab','gitlab',true,
            '{"repository":{"id":"42","name":"pipelines","full_name":"synthetic/pipelines","web_url":"https://gitlab.com/synthetic/pipelines"}}',id
        FROM organization_gitlab_connections WHERE organization_id=10;
        UPDATE projects SET pipeline_backend_data_source_id=(SELECT id FROM data_sources WHERE organization_id=10 AND slug='proposal-gitlab'),
            pipeline_backend_repo='gitlab.com/synthetic/pipelines' WHERE id=11;`)
	require.NoError(t, err)
}

func TestGitLabPublicationCredentialRenewal(t *testing.T) {
	if testing.Short() {
		t.Skip("requires PostgreSQL and a synthetic GitLab endpoint")
	}
	pinProposalFixtureDNS(t)
	db := e2edb.OpenIsolatedPostgresPool(t, "GitLab publication credential")
	_, err := db.Exec(t.Context(), `INSERT INTO organizations (id,name,slug) VALUES (10,'First','first');
		INSERT INTO projects (id,organization_id,name,slug) VALUES (11,10,'Visible','visible');`)
	require.NoError(t, err)
	for index, tc := range []struct {
		name             string
		refreshes, reads int32
	}{
		{"revoked-before-renewal", 0, 0},
		{"issuer-changed-before-renewal", 0, 0},
		{"renewed", 1, 1},
		{"issuer-changed-before-lookup", 0, 0},
		{"revoked-during-renewal", 1, 0},
		{"revoked-during-repository-lookup", 1, 1},
		{"scope-reduced-on-renewal", 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			var refreshes, reads atomic.Int32
			var allowed atomic.Bool
			allowed.Store(true)
			serveProposalFixtureForHost(t, "gitlab.com", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/oauth/token":
					assert.Equal(t, http.MethodPost, r.Method)
					r.Body = http.MaxBytesReader(w, r.Body, 4096)
					assert.NoError(t, r.ParseForm())
					if r.Form.Get("grant_type") == "authorization_code" {
						_, _ = w.Write([]byte(`{"access_token":"installation-access","refresh_token":"installation-refresh","expires_in":3600,"scope":"read_user api write_repository"}`))
						return
					}
					refreshes.Add(1)
					assert.Equal(t, "refresh_token", r.Form.Get("grant_type"))
					if tc.name == "revoked-during-renewal" {
						allowed.Store(false)
					}
					if tc.name == "scope-reduced-on-renewal" {
						_, _ = w.Write([]byte(`{"access_token":"renewed-access","refresh_token":"renewed-refresh","expires_in":3600,"scope":"read_user api"}`))
						return
					}
					_, _ = w.Write([]byte(`{"access_token":"renewed-access","refresh_token":"renewed-refresh","expires_in":3600,"scope":"read_user api write_repository"}`))
				case "/api/v4/user":
					assert.Equal(t, "Bearer installation-access", r.Header.Get("Authorization"))
					_, _ = w.Write([]byte(`{"id":36,"name":"Synthetic Account","username":"synthetic"}`))
				case "/api/v4/projects/42":
					reads.Add(1)
					assert.Equal(t, "Bearer renewed-access", r.Header.Get("Authorization"))
					if tc.name == "revoked-during-repository-lookup" {
						allowed.Store(false)
					}
					_, _ = w.Write([]byte(`{"id":42,"name":"pipelines","path_with_namespace":"synthetic/pipelines","web_url":"https://gitlab.com/synthetic/pipelines","http_url_to_repo":"https://gitlab.com/synthetic/pipelines.git","default_branch":"main"}`))
				default:
					t.Errorf("unexpected GitLab request %s", r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			baseURL := "https://gitlab.com"
			if tc.name == "issuer-changed-before-renewal" || tc.name == "issuer-changed-before-lookup" {
				baseURL += "/other-instance"
			}
			provider, err := gitlabcredential.New(gitlabcredential.Config{
				ClientID: "synthetic-client", ClientSecret: "synthetic-client-secret", RedirectURI: "https://example.test/return", BaseURL: baseURL,
			})
			require.NoError(t, err)
			stack := datasourcee2e.NewStack(t, db, credentialssvc.ProviderRegistry{"gitlab": provider})
			if index == 0 {
				seedGitLabProposalRepository(t, stack, true)
				require.NoError(t, projects.NewRepository().BindGitLabProposalAuthority(ctx, db, projects.BindProposalAuthorityParams{
					OrgSlug: "first", ProjectSlug: "visible", DataSourceSlug: "proposal-gitlab",
				}))
			}
			if tc.name != "issuer-changed-before-lookup" {
				_, err = db.Exec(ctx, `UPDATE credential_oauth_grants SET access_token_expires_at=clock_timestamp()-interval '1 minute'
					WHERE credential_id=(SELECT credential_id FROM organization_gitlab_connections WHERE organization_id=10)`)
				require.NoError(t, err)
			}
			dsRepo := datasources.New()
			stored, err := dsRepo.FindBySlug(ctx, db, "first", "proposal-gitlab")
			require.NoError(t, err)
			var bound model.PipelineProposalAuthorityPayload
			require.NoError(t, db.QueryRow(ctx, `SELECT id,publication_mode,provider_host,provider_repository_id,provider_account_id,
				executing_principal_id,executing_principal_display,authority_source
				FROM pipeline_proposal_authorities WHERE organization_id=10 AND project_id=11 AND revoked_at IS NULL`).Scan(
				&bound.ID, &bound.PublicationMode, &bound.ProviderHost, &bound.ProviderRepositoryID, &bound.ProviderAccountID,
				&bound.ExecutingPrincipalID, &bound.ExecutingPrincipalDisplay, &bound.AuthoritySource))
			bound.GitRepository, bound.GitBaseRef = "gitlab.com/synthetic/pipelines", "refs/heads/main"
			bound.GitDataSourceSlug, bound.GitConfigurationHash = stored.Slug.String(), model.GitConfigurationHash(stored.Config)
			bound.GitCredentialSlug = stored.Credential.Slug.String()
			bound.GitCredentialRevision = stored.Credential.UpdatedAt.UTC().Format(time.RFC3339Nano)
			oldVersion := credentialssvc.RuntimeCredentialVersion(stored.Credential.Slug, stored.Credential.UpdatedAt)
			if tc.name == "revoked-before-renewal" {
				allowed.Store(false)
			}
			guarded, _ := datasourcessvc.WithGitBranchProposalCredential(ctx, bound, func(ctx context.Context, version string) error {
				if !allowed.Load() {
					return authorization.ErrQueuedAuthorityLost
				}
				current, err := dsRepo.FindBySlug(ctx, db, "first", "proposal-gitlab")
				if err != nil {
					return err
				}
				if credentialssvc.RuntimeCredentialVersion(current.Credential.Slug, current.Credential.UpdatedAt) != version {
					return authorization.ErrQueuedAuthorityLost
				}
				return nil
			})
			source := stack.ServiceWithConfig(t, datasourcee2e.ServiceConfig{})
			auth, err := source.ResolveGitExecutionAuth(guarded, "first", "proposal-gitlab")
			require.Equal(t, tc.refreshes, refreshes.Load())
			require.Equal(t, tc.reads, reads.Load())
			current, lookupErr := dsRepo.FindBySlug(ctx, db, "first", "proposal-gitlab")
			require.NoError(t, lookupErr)
			currentVersion := credentialssvc.RuntimeCredentialVersion(current.Credential.Slug, current.Credential.UpdatedAt)
			if tc.refreshes == 0 {
				require.Equal(t, oldVersion, currentVersion)
			} else {
				require.NotEqual(t, oldVersion, currentVersion, "a dispatched renewal must preserve the rotated grant")
			}
			if tc.name == "renewed" {
				require.NoError(t, err)
				require.Equal(t, currentVersion, auth.CredentialReference)
				require.Equal(t, "42", auth.ProviderAPI.RepositoryPath)
				require.Equal(t, "https://gitlab.com/api/v4", auth.ProviderAPI.APIBaseURL)
				require.True(t, auth.ProviderAPI.ExpiresAt.After(time.Now()))
				clear(auth.CredentialsJSON)
			} else {
				require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
				require.Nil(t, auth)
			}
		})
	}
}
