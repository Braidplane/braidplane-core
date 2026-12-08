package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/projects"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/projectssvc"
)

type unavailableRepositorySetupPolicy struct{}

func (unavailableRepositorySetupPolicy) CheckSetup(_ context.Context, org, project slug.Slug) error {
	if org == "first" && (project == "repo-prepare-user" || project == "repo-prepare-machine" || project == "repo-prepare-gitlab" || project == "repo-provision") {
		return nil
	}
	panic("a setup read must not start setup")
}

func (unavailableRepositorySetupPolicy) CreateRepositorySource(ctx context.Context, source projectssvc.RepositorySourceService, org, project slug.Slug, actor model.EventActor, params *datasourcessvc.CreateParams) (*datasourcessvc.DataSource, error) {
	if org == "first" && project == "repo-provision" {
		return source.Create(ctx, org, actor, params)
	}
	panic("a setup read or prepare must not create a repository source")
}

func checkRepositorySetup(t *testing.T, db *pgxpool.Pool, user, writer, machine, native string, request func(*testing.T, string, string, string, string, int) string, call func(string, string, string, int) string) {
	t.Helper()
	const org, foreign = "/organizations/first", "/organizations/second"
	const current = "/projects/visible/repository-setup"
	const attempt = "/projects/visible/repository-setups/fixture-repo"
	const abandon = current + "/abandon"
	const abandonBody = `{"setup_slug":"fixture-repo","preserve_resources":true}`
	const abandonArgs = `{"path":{"project_slug":"visible"},"body":` + abandonBody + `}`
	const abandonTool = "abandon_project_repository_setup"
	const currentTool, attemptTool = "get_project_repository_setup", "get_project_repository_setup_attempt"
	const currentArgs = `{"path":{"project_slug":"visible"}}`
	const attemptArgs = `{"path":{"project_slug":"visible","setup_slug":"fixture-repo"}}`
	const hiddenAttemptArgs = `{"path":{"project_slug":"hidden","setup_slug":"fixture-repo"}}`
	exec := func(sql string) {
		t.Helper()
		_, err := db.Exec(t.Context(), sql)
		require.NoError(t, err)
	}
	exec(`
INSERT INTO project_repository_setups (organization_id,project_id,slug,request,result,status)
VALUES (10,11,'fixture-repo','{"provider":"github","owner":"fixture","repository_name":"local-repo","tracked_branch":"main","pipeline_dir":"pipelines","create_private_repository":true}',
        '{"repository_url":"https://synthetic-user:synthetic-secret@git.example.test/local.git?token=synthetic-secret"}','repository_created'),
       (20,21,'fixture-repo','{"provider":"github","owner":"fixture","repository_name":"foreign-repo","create_private_repository":true}',
        '{"repository_url":"https://git.example.test/foreign.git"}','repository_created');
`)
	for _, token := range []string{user, machine} {
		body := request(t, http.MethodGet, org+current, token, "", http.StatusOK)
		require.Contains(t, body, "https://git.example.test/local.git")
		require.NotContains(t, body, "synthetic-secret")
		require.JSONEq(t, body, mcpStructuredResult(t, call(token, currentTool, currentArgs, http.StatusOK)))
		request(t, http.MethodGet, org+attempt, token, "", http.StatusForbidden)
		require.Contains(t, call(token, attemptTool, attemptArgs, http.StatusOK), "AUTH_FORBIDDEN")
		request(t, http.MethodGet, foreign+current, token, "", http.StatusUnauthorized)
	}
	require.Contains(t, request(t, http.MethodGet, org+current, native, "", http.StatusOK), "synthetic-secret")
	exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10,19,NULL,14,'resource','project_repository_setups',authorization_id
FROM project_repository_setups WHERE organization_id=10 AND project_id=11
UNION ALL SELECT 10,NULL,15,14,'resource','project_repository_setups',authorization_id
FROM project_repository_setups WHERE organization_id=10 AND project_id=11;
`)
	for _, token := range []string{user, machine} {
		body := request(t, http.MethodGet, org+attempt, token, "", http.StatusOK)
		require.Contains(t, body, "local-repo")
		require.NotContains(t, body, "synthetic-secret")
		require.JSONEq(t, body, mcpStructuredResult(t, call(token, attemptTool, attemptArgs, http.StatusOK)))
		request(t, http.MethodGet, org+"/projects/hidden/repository-setups/fixture-repo", token, "", http.StatusForbidden)
		require.Contains(t, call(token, attemptTool, hiddenAttemptArgs, http.StatusOK), "AUTH_FORBIDDEN")
		request(t, http.MethodGet, foreign+attempt, token, "", http.StatusUnauthorized)
	}
	request(t, http.MethodPost, org+current, writer, "{}", http.StatusForbidden)
	request(t, http.MethodPost, org+abandon, writer, abandonBody, http.StatusForbidden)
	requireQueryCatalogToolError(t, call(writer, abandonTool, abandonArgs, http.StatusOK), "AUTH_FORBIDDEN")
	exec(`
INSERT INTO roles (id,organization_id,name,slug) VALUES (128,10,'Setup operator','setup-operator');
INSERT INTO permissions (resource,action) VALUES ('organizations','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 128,id FROM permissions WHERE (resource,action)=('organizations','update');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,128,'organization','organizations',10),(10,NULL,15,128,'organization','organizations',10);
`)
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM authorization_scoped_grants WHERE role_id=128 OR target_kind='project_repository_setups'`)
		require.NoError(t, err)
	})
	request(t, http.MethodPost, org+abandon, user, abandonBody, http.StatusForbidden)
	requireQueryCatalogToolError(t, call(user, abandonTool, abandonArgs, http.StatusOK), "AUTH_FORBIDDEN")
	request(t, http.MethodPost, foreign+abandon, writer, abandonBody, http.StatusUnauthorized)
	request(t, http.MethodPost, org+abandon, machine, `{"setup_slug":"unresolved","preserve_resources":true}`, http.StatusForbidden)
	unresolved := strings.Replace(abandonArgs, "fixture-repo", "unresolved", 1)
	requireQueryCatalogToolError(t, call(machine, abandonTool, unresolved, http.StatusOK), "AUTH_FORBIDDEN")
	wrongProject := strings.Replace(abandonArgs, "visible", "hidden", 1)
	requireQueryCatalogToolError(t, call(writer, abandonTool, wrongProject, http.StatusOK), "AUTH_FORBIDDEN")
	request(t, http.MethodPost, org+abandon, machine, `{"setup_slug":"fixture-repo","preserve_resources":false}`, http.StatusBadRequest)
	noConsent := strings.Replace(abandonArgs, "true", "false", 1)
	requireQueryCatalogToolError(t, call(machine, abandonTool, noConsent, http.StatusOK), "VALIDATION_FAILED")
	body := mcpStructuredResult(t, call(writer, abandonTool, abandonArgs, http.StatusOK))
	require.JSONEq(t, request(t, http.MethodPost, org+abandon, writer, abandonBody, http.StatusOK), body)
	require.Contains(t, body, `"abandoned_at"`)
	require.NotContains(t, body, "synthetic-secret")
	request(t, http.MethodGet, org+current, machine, "", http.StatusNoContent)
	for _, token := range []string{user, machine} {
		require.JSONEq(t, "{}", mcpStructuredResult(t, call(token, currentTool, currentArgs, http.StatusOK)))
		retained := request(t, http.MethodGet, org+attempt, token, "", http.StatusOK)
		require.Contains(t, retained, "abandoned_at")
		require.JSONEq(t, retained, mcpStructuredResult(t, call(token, attemptTool, attemptArgs, http.StatusOK)))
	}
	require.JSONEq(t, body, mcpStructuredResult(t, call(machine, abandonTool, abandonArgs, http.StatusOK)))

	exec(`
INSERT INTO project_repository_setups (organization_id,project_id,slug,request,result,status)
SELECT organization_id,project_id,'fixture-machine',request,result,'repository_created'
FROM project_repository_setups WHERE organization_id=10 AND project_id=11 AND slug='fixture-repo';
`)
	machineArgs := strings.Replace(abandonArgs, "fixture-repo", "fixture-machine", 1)
	requireQueryCatalogToolError(t, call(machine, abandonTool, machineArgs, http.StatusOK), "AUTH_FORBIDDEN")
	exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10,NULL,15,14,'resource','project_repository_setups',authorization_id
FROM project_repository_setups WHERE organization_id=10 AND project_id=11 AND slug='fixture-machine';
`)
	machineResult := mcpStructuredResult(t, call(machine, abandonTool, machineArgs, http.StatusOK))
	require.Contains(t, machineResult, `"abandoned_at"`)
	require.Contains(t, machineResult, `"slug":"fixture-machine"`)
	require.NotContains(t, machineResult, "synthetic-secret")
	request(t, http.MethodGet, org+current, machine, "", http.StatusNoContent)
}

func checkRepositorySetupPreparation(t *testing.T, db *pgxpool.Pool, user, machine, browser string,
	request func(*testing.T, string, string, string, string, int) string, modern, legacy mcpFixtureCall,
) {
	t.Helper()
	ctx := t.Context()
	exec := func(statement string) {
		t.Helper()
		_, err := db.Exec(ctx, statement)
		require.NoError(t, err)
	}
	exec(`
INSERT INTO projects(organization_id,name,slug) VALUES
(10,'Repository setup user','repo-prepare-user'),(10,'Repository setup machine','repo-prepare-machine'),
(10,'Repository setup GitLab','repo-prepare-gitlab');
INSERT INTO roles(organization_id,name,slug) VALUES(10,'Repository preparation','repo-prepare');
INSERT INTO permissions(resource,action) VALUES ('organizations','update'),('datasources','create') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions(role_id,permission_id)
SELECT r.id,p.id FROM roles r CROSS JOIN permissions p WHERE (r.organization_id,r.slug)=(10,'repo-prepare')
AND (p.resource,p.action) IN (('organizations','update'),('projects','update'));
INSERT INTO authorization_scoped_grants(organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10, actor.member_id,actor.key_id,r.id,'organization','organizations',10 FROM roles r
CROSS JOIN (VALUES(19,NULL::bigint),(NULL,15::bigint)) actor(member_id,key_id)
WHERE (r.organization_id,r.slug)=(10,'repo-prepare');`)
	defer func() {
		_, err := db.Exec(context.WithoutCancel(ctx), `DELETE FROM authorization_scoped_grants
WHERE role_id=(SELECT id FROM roles WHERE organization_id=10 AND slug='repo-prepare');
DELETE FROM github_app_install_intents WHERE organization_id=10 AND repository_setup_slug IN (
 SELECT s.slug FROM project_repository_setups s JOIN projects p ON p.id=s.project_id WHERE p.organization_id=10 AND p.slug='repo-prepare-machine'
);
DELETE FROM projects WHERE organization_id=10 AND slug IN ('repo-prepare-user','repo-prepare-machine','repo-prepare-gitlab');
DELETE FROM roles WHERE organization_id=10 AND slug='repo-prepare';`)
		require.NoError(t, err)
	}()
	const tool = "prepare_project_repository_setup"
	payload := func(provider string) string {
		return `{"provider":"` + provider + `","owner":"sample","repository_name":"pipeline-catalog","tracked_branch":"main","pipeline_dir":"team/pipelines","create_private_repository":true}`
	}
	args := func(project, body string) string {
		return `{"path":{"project_slug":"` + project + `"},"body":` + body + "}"
	}
	userProject, machineProject := "repo-prepare-user", "repo-prepare-machine"
	denied := modern(user, tool, args(userProject, payload("github")), http.StatusOK)
	require.Contains(t, denied, "AUTH_FORBIDDEN")
	exec(`INSERT INTO role_permissions(role_id,permission_id)
SELECT r.id,p.id FROM roles r CROSS JOIN permissions p WHERE (r.organization_id,r.slug)=(10,'repo-prepare')
AND (p.resource,p.action)=('datasources','create')`)
	for _, tc := range []struct {
		project, token, provider string
		call                     mcpFixtureCall
	}{{userProject, user, "github", modern}, {machineProject, machine, "github", legacy}, {"repo-prepare-gitlab", machine, "gitlab", legacy}} {
		body := payload(tc.provider)
		path := "/organizations/first/projects/" + tc.project + "/repository-setup"
		rest := request(t, http.MethodPost, path, tc.token, body, http.StatusOK)
		mcp := mcpStructuredResult(t, tc.call(tc.token, tool, args(tc.project, body), http.StatusOK))
		require.JSONEq(t, rest, mcp)
		require.Contains(t, mcp, `"status":"pending"`)
		var receipt struct {
			Slug      string `json:"slug"`
			ReviewURL string `json:"review_url"`
		}
		require.NoError(t, json.Unmarshal([]byte(mcp), &receipt))
		require.NotEmpty(t, receipt.Slug)
		require.Equal(t, "https://api.example.test/organizations/first/projects/"+tc.project+
			"?section=repository&repository_path=create&repository_review="+receipt.Slug, receipt.ReviewURL)
		reviewPath := path + "?expected_setup_slug=" + receipt.Slug
		request(t, http.MethodPost, reviewPath, tc.token, body, http.StatusForbidden)
		if tc.project == machineProject {
			approved := request(t, http.MethodPost, reviewPath, browser, body, http.StatusOK)
			require.Contains(t, approved, "https://github.com/apps/braidplane-test/installations/new?state=")
			var reviewer string
			require.NoError(t, db.QueryRow(ctx, `SELECT actor_slug FROM github_app_install_intents
				WHERE organization_id=10 AND repository_setup_slug=$1`, receipt.Slug).Scan(&reviewer))
			require.Equal(t, "member", reviewer)
		}
		require.NotContains(t, mcp, `"authorization_url"`)
		require.NotContains(t, mcp, `"repository_url"`)
	}
	var pending int
	err := db.QueryRow(ctx, `SELECT count(*) FROM project_repository_setups setup JOIN projects p ON p.id=setup.project_id
WHERE p.slug IN ('repo-prepare-user','repo-prepare-machine','repo-prepare-gitlab') AND setup.status='pending'`).Scan(&pending)
	require.NoError(t, err)
	require.Equal(t, 3, pending)
}

type delegatedSetupBootstrap struct {
	requests       []gitprovider.RepositoryBootstrapRequest
	afterFirstCall func()
	afterFinalCall func()
}

func (*delegatedSetupBootstrap) GitLabRepositoryInstance() (string, error) {
	return "https://gitlab.example.test/scm", nil
}

func (b *delegatedSetupBootstrap) BootstrapGitLabRepository(ctx context.Context, _ slug.Slug, request gitprovider.RepositoryBootstrapRequest) (*gitprovider.RepositoryBootstrapResult, error) {
	if err := providercall.Check(ctx); err != nil {
		return nil, err
	}
	b.requests = append(b.requests, request)
	result := &gitprovider.RepositoryBootstrapResult{
		Repository:   gitprovider.RepositoryRef{Provider: "gitlab", Owner: request.Owner, Name: request.Name},
		RepositoryID: "42", VerifiedInstance: "https://gitlab.example.test/scm",
		RemoteURL: gitLabSetupRepository + ".git",
	}
	if b.afterFirstCall != nil {
		b.afterFirstCall()
	}
	if err := providercall.Check(ctx); err != nil {
		return result, err
	}
	result.HeadSHA = gitLabSetupCommit
	if b.afterFinalCall != nil {
		b.afterFinalCall()
	}
	return result, nil
}

type gitLabSetupWriterFixture struct {
	credentialssvc.RepositoryProvider
	issuer    string
	lookups   atomic.Int32
	refreshes atomic.Int32
}

func (*gitLabSetupWriterFixture) OAuthScopePlan() credentialssvc.OAuthScopePlan {
	return credentialssvc.OAuthScopePlan{Required: []string{"read_user", "api", "write_repository"}}
}

func (*gitLabSetupWriterFixture) AuthorizationURL(context.Context, credentialssvc.AuthorizationURLParams) (string, error) {
	return "https://gitlab.example.test/scm/oauth/authorize", nil
}

func (f *gitLabSetupWriterFixture) ExchangeCode(context.Context, credentialssvc.ExchangeCodeParams) (credentialssvc.OAuthTokenSet, error) {
	return credentialssvc.OAuthTokenSet{
		GitLabBaseURL: f.issuer, AccessToken: "synthetic-gitlab-setup-access", RefreshToken: "synthetic-refresh",
		ExpiresAt: time.Now().Add(time.Hour), Scopes: []string{"read_user", "api", "write_repository"}, Account: credentialssvc.ProviderAccount{ID: "123"},
	}, nil
}

func (f *gitLabSetupWriterFixture) Refresh(context.Context, credentialssvc.RefreshParams) (credentialssvc.OAuthTokenSet, error) {
	f.refreshes.Add(1)
	return credentialssvc.OAuthTokenSet{}, xerror.Unexpected().Detail("GitLab setup binding must not refresh the writer")
}

func (f *gitLabSetupWriterFixture) ResolveRepository(_ context.Context, token, repositoryID string) (credentialssvc.ProviderRepository, error) {
	f.lookups.Add(1)
	if token != "synthetic-gitlab-setup-access" || repositoryID != "42" {
		return credentialssvc.ProviderRepository{}, xerror.Unexpected().Detail("unexpected GitLab setup repository")
	}
	return credentialssvc.ProviderRepository{
		ID: "42", Name: "pipelines", FullName: "sample/pipelines", DefaultBranch: "main",
		WebURL: gitLabSetupRepository, CloneURL: gitLabSetupRepository + ".git",
	}, nil
}

func configureGitLabSetupWriter(t *testing.T, db *pgxpool.Pool, credentials credentialssvc.Service) slug.Slug {
	t.Helper()
	ctx := t.Context()
	owner := credentialssvc.CredentialOwner{Kind: credentialssvc.CredentialOwnerKindOrganizationGitLab, OrgSlug: "first"}
	created, err := credentials.CreateOrganizationGitLabConnection(ctx, credentialssvc.CreateOrganizationGitLabConnectionParams{OrganizationSlug: owner.OrgSlug, Provider: "gitlab"})
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanup := context.WithoutCancel(ctx)
		_, err := db.Exec(cleanup, `DELETE FROM organization_gitlab_connections WHERE organization_id=10`)
		require.NoError(t, err)
		_, err = db.Exec(cleanup, `DELETE FROM credentials WHERE organization_id=10 AND slug=$1`, created.Credential.Slug)
		require.NoError(t, err)
	})
	install, err := credentials.StartOAuthInstall(ctx, credentialssvc.StartOAuthInstallParams{Owner: owner, Provider: "gitlab", Intent: credentialssvc.OAuthInstallIntentCreate, IncludeWriteScopes: true})
	require.NoError(t, err)
	callback, err := credentials.CompleteOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{Provider: "gitlab", State: install.State, Code: "synthetic-code"})
	require.NoError(t, err)
	return callback.Credential.Slug
}

const (
	gitLabSetupRepository = "https://gitlab.example.test/scm/sample/pipelines"
	gitLabSetupCommit     = "0123456789abcdef0123456789abcdef01234567"
)

type gitLabSetupSnapshot struct {
	t *testing.T
}

func (gitLabSetupSnapshot) SupportsDelegatedProjectSource() bool { return true }

func (snapshot gitLabSetupSnapshot) ExecuteGitSourceSnapshot(ctx context.Context, req pipelinegit.RemoteSourceRequest) (*pipelinegit.RemoteSourceSnapshot, error) {
	if err := providercall.Check(ctx); err != nil {
		return nil, err
	}
	t := snapshot.t
	if !assert.NotNil(t, req.Delegated) || !assert.NotNil(t, req.Auth.GitLabFileRead) {
		return nil, xerror.Unexpected().Detail("GitLab setup did not use a delegated snapshot")
	}
	assert.Equal(t, "123", req.Auth.GitLabFileRead.AccountID)
	assert.Equal(t, slug.Slug("repo-provision"), req.Delegated.Project)
	assert.Equal(t, datasourcessvc.AdoptPipelineBackendOperation, req.Delegated.Git.GitOperation())
	assert.Equal(t, req.DataSourceSlug, req.Delegated.Source)
	repository := repostore.NormalizeRemoteURL(gitLabSetupRepository)
	assert.Equal(t, repository, req.Delegated.Repository)
	assert.Equal(t, "main", req.Branch)
	assert.Equal(t, "team/pipelines", req.Delegated.PipelineDir)
	ref, commit := "refs/heads/main", gitLabSetupCommit
	const spec = `{"metadata":{"slug":"setup-pipeline","name":"Setup pipeline"},"steps":[{"kind":"query","slug":"read","query":{"data_source_ref":"warehouse","operation_type":"sql","operation_ref":"fetch-orders"}}]}`
	return &pipelinegit.RemoteSourceSnapshot{
		SourceRepo: &repository, SourceRef: &ref, LastAppliedCommit: &commit,
		Files: map[string][]byte{"team/pipelines/setup.pipeline.json": []byte(spec)},
	}, nil
}

func configureGitLabSetupBackend(t *testing.T, txm postgres.TransactionManager, service *projectBackendAdoptionFixture, sources datasourcessvc.Service, pipelineStore pipelinesvc.PipelineStore) {
	t.Helper()
	service.adopt = projectssvc.New(txm, projects.NewRepository(), nil, nil, sources,
		pipelineStore, nil, nil, nil, projectssvc.WithRemotePipelineBackendExecution(gitLabSetupSnapshot{t: t}, 8<<20))
	t.Cleanup(func() { service.adopt = nil })
}

func checkGitLabRepositoryProvisioning(t *testing.T, db *pgxpool.Pool, bootstrap *delegatedSetupBootstrap, audit *projectAudit, admission *observedAdmission,
	writer slug.Slug, gitLabWriter *gitLabSetupWriterFixture, credentials credentialssvc.Service, reader, user, machine, native string,
	request func(*testing.T, string, string, string, string, int) string, modern, legacy mcpFixtureCall,
) {
	t.Helper()
	ctx := t.Context()
	exec := func(statement string) {
		t.Helper()
		_, err := db.Exec(ctx, statement)
		require.NoError(t, err)
	}
	exec(`
INSERT INTO projects(organization_id,name,slug) VALUES(10,'Repository provisioning','repo-provision');
INSERT INTO roles(organization_id,name,slug) VALUES(10,'Repository provisioning','repo-provision');
INSERT INTO permissions(resource,action) VALUES ('organizations','update'),('projects','update'),('projects','read'),('datasources','create'),('datasources','update'),('datasources','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions(role_id,permission_id)
SELECT r.id,p.id FROM roles r CROSS JOIN permissions p WHERE (r.organization_id,r.slug)=(10,'repo-provision')
AND (p.resource,p.action) IN (('organizations','update'),('projects','update'),('projects','read'),('datasources','create'),('datasources','update'),('datasources','read'));
INSERT INTO authorization_scoped_grants(organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10, actor.member_id,actor.key_id,r.id,'organization','organizations',10 FROM roles r
CROSS JOIN (VALUES(19,NULL::bigint),(NULL,15::bigint)) actor(member_id,key_id)
WHERE (r.organization_id,r.slug)=(10,'repo-provision');`)
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(ctx), `DELETE FROM authorization_scoped_grants
WHERE role_id=(SELECT id FROM roles WHERE organization_id=10 AND slug='repo-provision');
DELETE FROM projects WHERE organization_id=10 AND slug='repo-provision';
DELETE FROM roles WHERE organization_id=10 AND slug='repo-provision';`)
		require.NoError(t, err)
	})
	const base = "/organizations/first/projects/repo-provision"
	const sourceTool = "bind_project_gitlab_repository_setup_source"
	const setupPayload = `{"provider":"gitlab","owner":"sample","repository_name":"pipelines","tracked_branch":"main","pipeline_dir":"team/pipelines","create_private_repository":true}`
	var setup struct {
		Slug string `json:"slug"`
	}
	preparation := modern(user, "prepare_project_repository_setup", mcpODCSArguments(t, "repo-provision", "", "", setupPayload, nil), http.StatusOK)
	require.NoError(t, json.Unmarshal([]byte(mcpStructuredResult(t, preparation)), &setup))
	require.NotEmpty(t, setup.Slug)
	const tool = "provision_project_gitlab_repository_setup"
	args := `{"path":{"project_slug":"repo-provision","setup_slug":"` + setup.Slug + `"}}`
	path := base + "/repository-setups/" + setup.Slug + "/provision-gitlab"
	bindPath := base + "/repository-setups/" + setup.Slug + "/bind-gitlab-source"
	cleanupSource := func() {
		cleanup := context.WithoutCancel(ctx)
		_, err := db.Exec(cleanup, `DELETE FROM projects WHERE organization_id=10 AND slug='repo-provision'`)
		require.NoError(t, err)
		_, err = db.Exec(cleanup, `DELETE FROM data_sources WHERE organization_id=10 AND slug=$1`, setup.Slug)
		require.NoError(t, err)
	}
	t.Cleanup(cleanupSource)
	request(t, http.MethodPost, bindPath, user, "", http.StatusBadRequest)
	request(t, http.MethodPost, path, reader, "", http.StatusForbidden)
	request(t, http.MethodPost, path, native, "", http.StatusForbidden)
	request(t, http.MethodPost, path, user, `{"repository":"wrong"}`, http.StatusBadRequest)
	requireMCPErrorCode(t, modern(user, tool, strings.Replace(args, "repo-provision", "hidden", 1), http.StatusOK), "AUTH_FORBIDDEN")
	require.Empty(t, bootstrap.requests)

	const dropCreate = `
DELETE FROM role_permissions rp USING roles r, permissions p
WHERE rp.role_id=r.id AND rp.permission_id=p.id AND (r.organization_id,r.slug)=(10,'repo-provision')
AND (p.resource,p.action)=('datasources','create');`
	bootstrap.afterFirstCall = func() { exec(dropCreate) }
	requireMCPErrorCode(t, legacy(machine, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
	require.Len(t, bootstrap.requests, 1)
	require.Equal(t, setup.Slug, bootstrap.requests[0].Marker)
	var status, id string
	require.NoError(t, db.QueryRow(ctx, `SELECT status, result->>'repository_id' FROM project_repository_setups
WHERE organization_id=10 AND slug=$1`, setup.Slug).Scan(&status, &id))
	require.Equal(t, "pending", status)
	require.Equal(t, "42", id)
	require.Equal(t, model.APIKeyEventActor("worker"), audit.actors[len(audit.actors)-1])
	require.Equal(t, map[string]any{
		"operation": "provisionProjectGitLabRepositorySetup", "setup_slug": setup.Slug, "status": "pending",
	}, audit.records[len(audit.records)-1].Metadata)

	const restoreCreate = `INSERT INTO role_permissions(role_id,permission_id)
SELECT r.id,p.id FROM roles r CROSS JOIN permissions p WHERE (r.organization_id,r.slug)=(10,'repo-provision')
AND (p.resource,p.action)=('datasources','create');`
	exec(restoreCreate)
	bootstrap.afterFirstCall = nil
	bootstrap.afterFinalCall = func() { exec(dropCreate) }
	denied := request(t, http.MethodPost, path, user, "", http.StatusForbidden)
	require.NotContains(t, denied, "gitlab.example.test")
	require.NotContains(t, denied, "0123456789abcdef")

	retained := request(t, http.MethodGet, base+"/repository-setup", reader, "", http.StatusOK)
	require.Contains(t, retained, `"status":"repository_created"`)
	require.Contains(t, retained, "gitlab.example.test/scm/sample/pipelines")
	require.Equal(t, model.UserEventActor("member"), audit.actors[len(audit.actors)-1])

	exec(restoreCreate)
	bootstrap.afterFinalCall = nil
	rest := request(t, http.MethodPost, path, user, "", http.StatusOK)
	require.Contains(t, rest, `"status":"repository_created"`)
	require.NotContains(t, rest, `"authorization_url"`)
	require.JSONEq(t, rest, mcpStructuredResult(t, modern(user, tool, args, http.StatusOK)))
	require.JSONEq(t, rest, mcpStructuredResult(t, legacy(machine, tool, args, http.StatusOK)))
	require.Len(t, bootstrap.requests, 2)
	require.Equal(t, "42", bootstrap.requests[1].ExpectedRepositoryID)
	require.Equal(t, "https://gitlab.example.test/scm", bootstrap.requests[1].ExpectedInstance)
	require.Equal(t, model.UserEventActor("member"), audit.actors[len(audit.actors)-1])

	request(t, http.MethodPost, bindPath, reader, "", http.StatusForbidden)
	request(t, http.MethodPost, bindPath, user, `{"repository":"wrong"}`, http.StatusBadRequest)
	requireMCPErrorCode(t, modern(user, sourceTool, strings.Replace(args, "repo-provision", "hidden", 1), http.StatusOK), "AUTH_FORBIDDEN")
	admission.afterDataSourceCheck = func(context.Context) error { return xerror.ValidationFailed().Detail("synthetic source limit") }
	t.Cleanup(func() { admission.afterDataSourceCheck = nil })
	request(t, http.MethodPost, bindPath, user, "", http.StatusBadRequest)
	var sources int
	require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM data_sources WHERE organization_id=10 AND slug=$1`, setup.Slug).Scan(&sources))
	require.Zero(t, sources)
	admission.afterDataSourceCheck = nil

	bound := mcpStructuredResult(t, legacy(machine, sourceTool, args, http.StatusOK))
	require.Contains(t, bound, `"status":"source_created"`)
	require.NotContains(t, bound, "synthetic-gitlab-setup-access")
	admission.afterDataSourceCheck = func(context.Context) error {
		return xerror.ValidationFailed().Detail("synthetic source limit after binding")
	}
	require.JSONEq(t, bound, request(t, http.MethodPost, bindPath, user, "", http.StatusOK))
	require.JSONEq(t, bound, mcpStructuredResult(t, modern(user, sourceTool, args, http.StatusOK)))

	var active, tested, readOnly bool
	var credential, webURL, repositoryID string
	require.NoError(t, db.QueryRow(ctx, `SELECT ds.is_active, ds.last_tested_at IS NOT NULL, ds.read_only, c.slug,
  ds.config->'repository'->>'web_url', ds.config->'repository'->>'id'
  FROM data_sources ds JOIN credentials c ON c.id=ds.credential_id WHERE ds.organization_id=10 AND ds.slug=$1`, setup.Slug).
		Scan(&active, &tested, &readOnly, &credential, &webURL, &repositoryID))
	require.False(t, active)
	require.False(t, tested)
	require.False(t, readOnly)
	require.Equal(t, writer.String(), credential)
	require.Equal(t, "https://gitlab.example.test/scm/sample/pipelines", webURL)
	require.Equal(t, "42", repositoryID)
	require.Len(t, bootstrap.requests, 2)
	require.Zero(t, gitLabWriter.lookups.Load())
	require.Zero(t, gitLabWriter.refreshes.Load())

	admission.afterDataSourceCheck = nil
	activate := fmt.Sprintf(`{"path":{"ds_slug":%q}}`, setup.Slug)
	const activateTool = "attach_data_source_organization_gitlab_connection"
	adoptBody := fmt.Sprintf(`{"mode":"adopt_existing","data_source_slug":%q,"tracked_branch":"main","pipeline_dir":"team/pipelines","expected_repository":%q}`,
		setup.Slug, repostore.NormalizeRemoteURL(webURL))
	adoptArgs := mcpODCSArguments(t, "repo-provision", "", "", adoptBody, nil)
	const adoptTool = "adopt_project_pipeline_backend"
	inactive := modern(user, adoptTool, adoptArgs, http.StatusOK)
	require.Contains(t, inactive, `"isError":true`)
	require.Zero(t, gitLabWriter.lookups.Load())

	require.JSONEq(t, "{}", mcpStructuredResult(t, legacy(machine, activateTool, activate, http.StatusOK)))
	require.Positive(t, gitLabWriter.lookups.Load())
	require.NoError(t, db.QueryRow(ctx, `SELECT is_active, last_tested_at IS NOT NULL FROM data_sources
WHERE organization_id=10 AND slug=$1`, setup.Slug).Scan(&active, &tested))
	require.True(t, active)
	require.True(t, tested)

	adopted := mcpStructuredResult(t, modern(user, adoptTool, adoptArgs, http.StatusOK))
	require.Contains(t, adopted, gitLabSetupCommit)
	require.Contains(t, adopted, setup.Slug)
	require.NotContains(t, adopted, "synthetic-gitlab-setup-access")
	readSetup := `{"path":{"project_slug":"repo-provision"}}`
	attached := mcpStructuredResult(t, legacy(machine, "get_project_repository_setup", readSetup, http.StatusOK))
	require.Contains(t, attached, `"status":"attached"`)
	require.Contains(t, attached, gitLabSetupCommit)
	require.JSONEq(t, attached, request(t, http.MethodGet, base+"/repository-setup", user, "", http.StatusOK))
	var linked, imported bool
	require.NoError(t, db.QueryRow(ctx, `
SELECT ds.slug=$1 AND s.status='attached' AND s.lease_owner IS NULL AND p.pipeline_backend_first_commit_sha=$2,
       EXISTS (SELECT 1 FROM pipeline_specs ps WHERE ps.project_id=p.id AND ps.slug='setup-pipeline'
           AND ps.source_path='team/pipelines/setup.pipeline.json' AND ps.last_applied_commit=$2 AND ps.deleted_at IS NULL)
FROM projects p JOIN data_sources ds ON (ds.organization_id,ds.id)=(p.organization_id,p.pipeline_backend_data_source_id)
JOIN project_repository_setups s ON (s.organization_id,s.project_id,s.slug)=(p.organization_id,p.id,ds.slug)
WHERE p.organization_id=10 AND p.slug='repo-provision'`, setup.Slug, gitLabSetupCommit).Scan(&linked, &imported))
	require.True(t, linked)
	require.True(t, imported)
	require.Len(t, bootstrap.requests, 2)

	exec(`UPDATE credential_oauth_grants SET access_token_expires_at = NULL
WHERE credential_id=(SELECT credential_id FROM organization_gitlab_connections WHERE organization_id=10)`)
	unrecorded := request(t, http.MethodPost, bindPath, user, "", http.StatusBadRequest)
	require.Contains(t, unrecorded, "GITLAB_REPOSITORY_GRANT_EXPIRED")
	exec(`UPDATE credential_oauth_grants SET access_token_expires_at = clock_timestamp() - interval '1 minute'
WHERE credential_id=(SELECT credential_id FROM organization_gitlab_connections WHERE organization_id=10)`)
	expired := request(t, http.MethodPost, bindPath, user, "", http.StatusBadRequest)
	require.Contains(t, expired, "GITLAB_REPOSITORY_GRANT_EXPIRED")
	require.Zero(t, gitLabWriter.refreshes.Load())

	gitLabWriter.issuer = "https://gitlab.example.test/different"
	owner := credentialssvc.CredentialOwner{Kind: credentialssvc.CredentialOwnerKindOrganizationGitLab, OrgSlug: "first"}
	install, err := credentials.StartOAuthInstall(ctx, credentialssvc.StartOAuthInstallParams{Owner: owner, Provider: "gitlab", Intent: credentialssvc.OAuthInstallIntentRotate, IncludeWriteScopes: true})
	require.NoError(t, err)
	replaced, err := credentials.CompleteOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{Provider: "gitlab", State: install.State, Code: "synthetic-cross-instance-code"})
	require.NoError(t, err)
	require.NotEqual(t, writer, replaced.Credential.Slug)
	t.Cleanup(func() {
		cleanupSource()
		cleanup := context.WithoutCancel(ctx)
		_, err := db.Exec(cleanup, `DELETE FROM organization_gitlab_connections WHERE organization_id=10`)
		require.NoError(t, err)
		_, err = db.Exec(cleanup, `DELETE FROM credentials WHERE organization_id=10 AND slug=$1`, replaced.Credential.Slug)
		require.NoError(t, err)
	})
	require.NoError(t, db.QueryRow(ctx, `SELECT c.slug FROM data_sources ds
JOIN credentials c ON c.id=ds.credential_id WHERE ds.organization_id=10 AND ds.slug=$1`, setup.Slug).Scan(&credential))
	require.Equal(t, replaced.Credential.Slug.String(), credential)
	mismatched := request(t, http.MethodPost, bindPath, user, "", http.StatusBadRequest)
	require.Contains(t, mismatched, "GITLAB_REPOSITORY_GRANT_UNVERIFIED")
}
