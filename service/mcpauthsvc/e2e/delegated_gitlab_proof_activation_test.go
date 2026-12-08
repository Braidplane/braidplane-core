package e2e

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres/gitlabproofwebhooks"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	gitlabcredential "github.com/Braidplane/braidplane-core/service/credentialssvc/provider/gitlab"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/gitlabproofwebhooksvc"
	"github.com/Braidplane/braidplane-core/service/proofconfigsvc"
)

type gitLabProofSourceFixture struct {
	proofconfigsvc.DataSources
	setup func(context.Context, slug.Slug, slug.Slug, string) error
}

func (s *gitLabProofSourceFixture) EnsureDelegatedProofWebhook(ctx context.Context, org, source slug.Slug, projectID string) error {
	if s.setup == nil {
		return xerror.Unexpected().Detail("unexpected synthetic GitLab Proof setup")
	}
	return s.setup(ctx, org, source, projectID)
}

func checkDelegatedGitLabProofActivation(t *testing.T, db *pgxpool.Pool, sources *gitLabProofSourceFixture, user, machine string,
	request func(*testing.T, string, string, string, string, int) string, setAvailable func(bool), calls ...mcpFixtureCall,
) {
	t.Helper()
	ctx := t.Context()
	exec := func(statement string, args ...any) {
		t.Helper()
		_, err := db.Exec(ctx, statement, args...)
		require.NoError(t, err)
	}
	const access = "synthetic-project-token"
	const refreshedAccess = "synthetic-refreshed-project-token"
	var baseURL string
	var revokeAtLookup atomic.Bool
	var providerWrites, refreshed atomic.Int32
	gitLab := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.Method + " " + r.URL.Path {
		case "POST /oauth/token":
			r.Body = http.MaxBytesReader(w, r.Body, 4096)
			if !assert.NoError(t, r.ParseForm()) {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if r.Form.Get("grant_type") == "refresh_token" {
				refreshed.Add(1)
				assert.Equal(t, "synthetic-project-refresh", r.Form.Get("refresh_token"))
				_, _ = fmt.Fprintf(w, `{"access_token":%q,"refresh_token":"synthetic-rotated-refresh","expires_in":3600,"scope":"api read_user write_repository"}`, refreshedAccess)
				return
			}
			assert.Equal(t, "authorization_code", r.Form.Get("grant_type"))
			_, _ = fmt.Fprintf(w, `{"access_token":%q,"refresh_token":"synthetic-project-refresh","expires_in":3600,"scope":"api read_user write_repository"}`, access)
		case "GET /api/v4/user":
			assert.Equal(t, "Bearer "+access, r.Header.Get("Authorization"))
			_, _ = w.Write([]byte(`{"id":36,"name":"Synthetic Account","username":"synthetic"}`))
		case "GET /api/v4/projects/9583":
			assert.Equal(t, "Bearer "+refreshedAccess, r.Header.Get("Authorization"))
			if revokeAtLookup.CompareAndSwap(true, false) {
				scope := authorization.DelegationScopeKey(authorization.SourceDelegatedUser, authorization.OperationSetupGitLabProofWebhook)
				_, err := db.Exec(ctx, `UPDATE mcp_oauth_grants SET operation_scope_keys=array_remove(operation_scope_keys,$1)
WHERE grant_id=(SELECT grant_id FROM mcp_oauth_credentials WHERE credential_hash=$2)`, scope, oauthflow.HashState(user))
				assert.NoError(t, err)
			}
			_, _ = fmt.Fprintf(w, `{"id":9583,"name":"etl","path_with_namespace":"proof/etl","web_url":%q,"http_url_to_repo":%q,"default_branch":"main"}`, baseURL+"/proof/etl", baseURL+"/proof/etl.git")
		case "POST /api/v4/projects/9583/hooks":
			assert.Equal(t, "Bearer "+refreshedAccess, r.Header.Get("Authorization"))
			providerWrites.Add(1)
			_, _ = w.Write([]byte(`{"id":81,"project_id":9583}`))
		default:
			t.Errorf("unexpected synthetic GitLab request %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	baseURL = gitLab.URL
	previousTransport := http.DefaultTransport
	http.DefaultTransport = gitLab.Client().Transport
	t.Cleanup(func() { http.DefaultTransport = previousTransport; gitLab.Close() })
	adapter, err := gitlabcredential.New(gitlabcredential.Config{
		ClientID: "synthetic-client", ClientSecret: "synthetic-secret",
		RedirectURI: "https://example.test/return", BaseURL: baseURL,
	})
	require.NoError(t, err)
	stack := datasourcee2e.NewStack(t, db, credentialssvc.ProviderRegistry{"gitlab": adapter})
	owner := credentialssvc.CredentialOwner{Kind: credentialssvc.CredentialOwnerKindOrganizationGitLab, OrgSlug: "first"}
	_, err = stack.Credentials.CreateOrganizationGitLabConnection(ctx, credentialssvc.CreateOrganizationGitLabConnectionParams{OrganizationSlug: "first", Provider: "gitlab"})
	require.NoError(t, err)
	install, err := stack.Credentials.StartOAuthInstall(ctx, credentialssvc.StartOAuthInstallParams{Owner: owner, Provider: "gitlab", Intent: credentialssvc.OAuthInstallIntentCreate, IncludeWriteScopes: true})
	require.NoError(t, err)
	_, err = stack.Credentials.CompleteOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{Provider: "gitlab", State: install.State, Code: "synthetic-code"})
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(ctx), `WITH removed AS (
DELETE FROM organization_gitlab_connections WHERE organization_id=10 RETURNING credential_id
) DELETE FROM credentials WHERE id IN (SELECT credential_id FROM removed)`)
		require.NoError(t, err)
	})
	exec(`UPDATE credential_oauth_grants g SET access_token_expires_at=clock_timestamp()-interval '1 minute'
FROM organization_gitlab_connections c WHERE c.organization_id=10 AND g.credential_id=c.credential_id`)
	exec(`INSERT INTO data_sources(id,organization_id,credential_id,slug,name,type,config,is_active,organization_gitlab_connection_id)
SELECT 9581,10,credential_id,'gitlab-proof-activation','GitLab Proof fixture','gitlab',
    jsonb_build_object('repository',jsonb_build_object('id','9583','name','etl','full_name','proof/etl','web_url',$1::text)),true,id
FROM organization_gitlab_connections WHERE organization_id=10`, baseURL+"/proof/etl")
	exec(`INSERT INTO projects(id,organization_id,slug,name,pipeline_backend_data_source_id,pipeline_backend_repo,pipeline_backend_tracked_branch,pipeline_backend_pipeline_dir)
VALUES (9581,10,'gitlab-proof-activation','GitLab Proof fixture',9581,'https://gitlab.example.test/proof/etl','main','pipelines');
INSERT INTO project_environments(id,organization_id,project_id,environment_id) VALUES (9581,10,9581,71);
INSERT INTO roles(id,organization_id,name,slug) VALUES
    (9581,10,'GitLab Proof source','gitlab-proof-source'), (9582,10,'GitLab Proof pipelines','gitlab-proof-pipelines'),
    (9583,10,'GitLab Proof project','gitlab-proof-project'), (9584,10,'GitLab Proof environment','gitlab-proof-environment');
INSERT INTO permissions(resource,action) VALUES
    ('environments','read'), ('datasources','read'), ('datasources','update'),('pipelines','read'),('pipelines','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions(role_id,permission_id)
SELECT CASE resource WHEN 'datasources' THEN 9581 WHEN 'pipelines' THEN 9582 WHEN 'projects' THEN 9583 ELSE 9584 END,id
FROM permissions WHERE (resource,action) IN (('datasources','read'),('datasources','update'),('pipelines','read'),('pipelines','update'),('projects','read'),('environments','read'));
INSERT INTO authorization_scoped_grants(organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id) VALUES
    (10,19,NULL,9581,'resource','datasources',9581), (10,NULL,15,9581,'resource','datasources',9581),
    (10,19,NULL,9582,'organization','organizations',10), (10,NULL,15,9582,'organization','organizations',10),
    (10,19,NULL,9583,'resource','projects',9581), (10,NULL,15,9583,'resource','projects',9581),
    (10,19,NULL,9584,'resource','project_environments',9581), (10,NULL,15,9584,'resource','project_environments',9581);`)
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(ctx), `DELETE FROM proof_change_candidate_mappings WHERE data_source_id=9581;
DELETE FROM authorization_scoped_grants WHERE role_id BETWEEN 9581 AND 9584;
DELETE FROM role_permissions WHERE role_id BETWEEN 9581 AND 9584;
DELETE FROM roles WHERE id BETWEEN 9581 AND 9584;
DELETE FROM project_environments WHERE id=9581;
DELETE FROM projects WHERE id=9581;
DELETE FROM data_sources WHERE id=9581;`)
		require.NoError(t, err)
	})
	cipher, err := crypto.NewCredentialKeyring("test", map[string][]byte{"test": make([]byte, 32)}, make([]byte, 32))
	require.NoError(t, err)
	manager, err := gitlabproofwebhooksvc.New(stack.Txm, gitlabproofwebhooks.New(), cipher,
		"https://app.example.test", gitprovider.Config{BaseURL: baseURL, AllowPrivateHosts: true})
	require.NoError(t, err)
	sourceService, err := datasourcessvc.New(stack.Txm, stack.Repo, stack.SchemaRepo, nil, stack.Credentials,
		datasourcessvc.NewNoopGitHubAppManager(), manager, stack.Admission, nil, nil, datasourcee2e.SchemaImportProducerStub{}, datasourcessvc.ServiceConfig{})
	require.NoError(t, err)
	setup, ok := sourceService.(datasourcessvc.DelegatedGitLabProofWebhookSetup)
	require.True(t, ok)
	sources.setup = setup.EnsureDelegatedProofWebhook
	t.Cleanup(func() { sources.setup = nil; setAvailable(false) })
	const path = "/organizations/first/data-sources/gitlab-proof-activation/proof/activation"
	const tool = "enable_data_source_proof"
	const body = `{"expected_repository_id":"9583","targets":[{"project_slug":"gitlab-proof-activation","environment_slug":"catalog-qa","target_ref":"refs/heads/main","pipeline_path":"pipelines/runs.yaml"}]}`
	const args = `{"path":{"ds_slug":"gitlab-proof-activation"},"body":` + body + `}`
	const response = `{"data_source_slug":"gitlab-proof-activation","enabled":true,"publish_checks":false}`
	request(t, http.MethodPost, path, user, body, http.StatusServiceUnavailable)
	for _, call := range calls {
		requireMCPErrorCode(t, call(user, tool, args, http.StatusOK), "MCP_CAPABILITY_UNAVAILABLE")
	}
	setAvailable(true)
	scope := authorization.DelegationScopeKey(authorization.SourceDelegatedUser, authorization.OperationSetupGitLabProofWebhook)
	require.NotEmpty(t, scope)
	tokenHash := oauthflow.HashState(user)
	exec(`UPDATE mcp_oauth_grants SET operation_scope_keys=array_remove(operation_scope_keys,$1)
WHERE grant_id=(SELECT grant_id FROM mcp_oauth_credentials WHERE credential_hash=$2)`, scope, tokenHash)
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(ctx), `UPDATE mcp_oauth_grants SET operation_scope_keys=array_append(array_remove(operation_scope_keys,$1),$1)
WHERE grant_id=(SELECT grant_id FROM mcp_oauth_credentials WHERE credential_hash=$2)`, scope, tokenHash)
		require.NoError(t, err)
	})
	request(t, http.MethodPost, path, user, body, http.StatusForbidden)
	for _, call := range calls {
		requireMCPErrorCode(t, call(user, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
	}
	require.Zero(t, providerWrites.Load())
	require.Zero(t, refreshed.Load())
	exec(`UPDATE mcp_oauth_grants SET operation_scope_keys=array_append(operation_scope_keys,$1)
WHERE grant_id=(SELECT grant_id FROM mcp_oauth_credentials WHERE credential_hash=$2)`, scope, tokenHash)
	revokeAtLookup.Store(true)
	request(t, http.MethodPost, path, user, body, http.StatusForbidden)
	require.EqualValues(t, 1, refreshed.Load())
	require.Zero(t, providerWrites.Load(), "losing provider consent during lookup stops before hook setup")
	exec(`UPDATE mcp_oauth_grants SET operation_scope_keys=array_append(operation_scope_keys,$1)
WHERE grant_id=(SELECT grant_id FROM mcp_oauth_credentials WHERE credential_hash=$2)`, scope, tokenHash)
	require.JSONEq(t, response, request(t, http.MethodPost, path, user, body, http.StatusOK))
	for _, call := range calls {
		require.JSONEq(t, response, mcpStructuredResult(t, call(machine, tool, args, http.StatusOK)))
	}
	require.EqualValues(t, 1, refreshed.Load())
	require.EqualValues(t, 1, providerWrites.Load(), "the retained webhook is reused by both MCP revisions")
	var status string
	var hookID int64
	require.NoError(t, db.QueryRow(ctx, "SELECT status, hook_id FROM gitlab_proof_webhooks WHERE data_source_id=9581").Scan(&status, &hookID))
	require.Equal(t, "active", status)
	require.EqualValues(t, 81, hookID)
	var principal string
	require.NoError(t, db.QueryRow(ctx, `SELECT origin.principal_id FROM proof_change_candidate_mappings mapping
JOIN proof_change_mapping_delegations origin ON origin.mapping_id=mapping.id
WHERE mapping.data_source_id=9581 AND mapping.disabled_at IS NULL`).Scan(&principal))
	require.Equal(t, "api_key:15", principal)
}
