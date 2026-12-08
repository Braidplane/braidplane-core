package e2e

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/projectssvc"
)

type unavailableRepositorySetupPolicy struct{}

func (unavailableRepositorySetupPolicy) CheckSetup(_ context.Context, org, project slug.Slug) error {
	if org == "first" && (project == "repo-prepare-user" || project == "repo-prepare-machine") {
		return nil
	}
	panic("a setup read must not start setup")
}

func (unavailableRepositorySetupPolicy) CreateRepositorySource(context.Context, projectssvc.RepositorySourceService, slug.Slug, slug.Slug, model.EventActor, *datasourcessvc.CreateParams) (*datasourcessvc.DataSource, error) {
	panic("a setup read must not create a repository source")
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

func checkRepositorySetupPreparation(t *testing.T, db *pgxpool.Pool, user, machine string,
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
(10,'Repository setup user','repo-prepare-user'),(10,'Repository setup machine','repo-prepare-machine');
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
DELETE FROM projects WHERE organization_id=10 AND slug IN ('repo-prepare-user','repo-prepare-machine');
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
	require.Contains(t, legacy(machine, tool, args(machineProject, payload("github")), http.StatusOK), "VALIDATION_FAILED")
	for _, tc := range []struct {
		project, token, provider string
		call                     mcpFixtureCall
	}{{userProject, user, "github", modern}, {machineProject, machine, "gitlab", legacy}} {
		body := payload(tc.provider)
		path := "/organizations/first/projects/" + tc.project + "/repository-setup"
		rest := request(t, http.MethodPost, path, tc.token, body, http.StatusOK)
		mcp := mcpStructuredResult(t, tc.call(tc.token, tool, args(tc.project, body), http.StatusOK))
		require.JSONEq(t, rest, mcp)
		require.Contains(t, mcp, `"status":"pending"`)
		require.Contains(t, mcp, "https://api.example.test/organizations/first/projects/"+tc.project)
		require.NotContains(t, mcp, `"authorization_url"`)
		require.NotContains(t, mcp, `"repository_url"`)
	}
	var pending int
	err := db.QueryRow(ctx, `SELECT count(*) FROM project_repository_setups setup JOIN projects p ON p.id=setup.project_id
WHERE p.slug IN ('repo-prepare-user','repo-prepare-machine') AND setup.status='pending'`).Scan(&pending)
	require.NoError(t, err)
	require.Equal(t, 2, pending)
}
