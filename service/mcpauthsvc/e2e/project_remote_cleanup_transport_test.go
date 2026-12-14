package e2e

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	transport "github.com/Braidplane/braidplane-core/transport/http"
)

func checkDelegatedProjectGitCleanupTransport(t *testing.T, db *pgxpool.Pool, server *transport.Server, tokens *mcpauthsvc.TokenService,
	user, machine, withoutCleanup string, request func(*testing.T, string, string, string, string, int) string, audit *projectAudit,
) {
	t.Helper()
	ctx := t.Context()
	_, err := db.Exec(ctx, `
INSERT INTO roles (id,organization_id,name,slug) VALUES
    (81260,10,'Remote fixture deleter','remote-fixture-deleter'), (81261,10,'Remote fixture source reader','remote-fixture-source-reader');
INSERT INTO permissions (resource,action) VALUES ('projects','delete'), ('datasources','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 81260,id FROM permissions WHERE (resource,action)=('projects','delete');
INSERT INTO role_permissions (role_id,permission_id) SELECT 81261,id FROM permissions WHERE (resource,action)=('datasources','read');
INSERT INTO credentials (id, organization_id, slug, kind, credential_type, status, encrypted_payload)
VALUES (81260,10,'remote-fixture-static','static_secret','git','active','synthetic');
INSERT INTO data_sources (id,organization_id,credential_id,slug,name,type,config,is_active)
SELECT id,10,81260,'remote-fixture-source-' || type,'Remote fixture source ' || type,type,
    '{"repo_url":"https://git.example.test/fixtures/cleanup.git","default_branch":"main"}',true
FROM (VALUES (81260,'git'),(81261,'github'),(81262,'gitlab')) AS fixture(id,type);
INSERT INTO projects (id,organization_id,name,slug,pipeline_backend_data_source_id,pipeline_backend_repo,pipeline_backend_tracked_branch,pipeline_backend_pipeline_dir)
SELECT id,10,slug,slug,source_id,'https://git.example.test/fixtures/cleanup.git',slug,slug
FROM (VALUES (81261,'remote-fixture-rest',81260),(81262,'remote-fixture-modern',81261),(81263,'remote-fixture-legacy',81262),
    (81264,'remote-fixture-no-scope',81260),(81265,'remote-fixture-no-source-access',81260)) AS fixture(id,slug,source_id);
INSERT INTO pipeline_specs (id,project_id,slug,spec_jsonb,source_path,source_ref,last_applied_commit)
SELECT id,id,'pipe','{}',slug || '/pipe.yml','refs/heads/' || slug,repeat('a',40) FROM projects WHERE id BETWEEN 81261 AND 81265;
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,81260,'resource','projects',81261),(10,19,NULL,81260,'resource','projects',81262),
       (10,NULL,15,81260,'resource','projects',81263),(10,19,NULL,81260,'resource','projects',81264),
       (10,19,NULL,81260,'resource','projects',81265),(10,19,NULL,81261,'resource','datasources',81260),
       (10,19,NULL,81261,'resource','datasources',81261),(10,NULL,15,81261,'resource','datasources',81262);
INSERT INTO github_app_installations (id, organization_id, installation_id, account_id, account_login, account_type, repository_selection)
VALUES (81263,10,91263,91264,'transport-fixture','Organization','selected');
INSERT INTO github_app_repositories (id, organization_id, installation_id, repository_id, full_name, owner_login, name)
VALUES (81263,10,81263,91265,'transport-fixture/pipelines','transport-fixture','pipelines');
INSERT INTO data_sources (id,organization_id,credential_id,slug,name,type,config,is_active)
VALUES (81263,10,81260,'remote-fixture-managed-github','Managed fixture GitHub source','github',
    '{"repository":{"id":"91265","name":"pipelines","full_name":"transport-fixture/pipelines","web_url":"https://github.com/transport-fixture/pipelines"}}',true);
INSERT INTO projects (id,organization_id,name,slug,pipeline_backend_data_source_id,pipeline_backend_repo,pipeline_backend_tracked_branch,pipeline_backend_pipeline_dir)
SELECT id,10,slug,slug,81263,'github.com/transport-fixture/pipelines',slug,slug
FROM (VALUES (81266,'remote-fixture-managed-rest'),(81267,'remote-fixture-managed-modern'),(81268,'remote-fixture-managed-legacy')) AS fixture(id,slug);
INSERT INTO pipeline_specs (id,project_id,slug,spec_jsonb,source_path,source_ref,last_applied_commit)
SELECT id,id,'pipe','{}',slug || '/pipe.yml','refs/heads/' || slug,repeat('a',40) FROM projects WHERE id BETWEEN 81266 AND 81268;
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,81260,'resource','projects',81266),(10,19,NULL,81260,'resource','projects',81267),
       (10,NULL,15,81260,'resource','projects',81268),(10,19,NULL,81261,'resource','datasources',81263),
       (10,NULL,15,81261,'resource','datasources',81263);
INSERT INTO credentials (id, organization_id, slug, kind, status)
VALUES (81264,10,'remote-fixture-gitlab-oauth','oauth2_grant','active');
INSERT INTO organization_gitlab_connections (id, organization_id, credential_id) VALUES (81264,10,81264);
INSERT INTO credential_oauth_grants (credential_id, provider, encrypted_token_set, access_token_expires_at, scopes, account)
VALUES (81264,'gitlab','synthetic',now()+interval '1 hour',ARRAY['api'],'{"ID":"91266"}');
INSERT INTO data_sources (id,organization_id,credential_id,organization_gitlab_connection_id,slug,name,type,config,is_active)
VALUES (81264,10,81264,81264,'remote-fixture-managed-gitlab','Managed fixture GitLab source','gitlab',
    '{"repository":{"id":"91267","name":"pipelines","full_name":"transport-fixture/pipelines","web_url":"https://gitlab.example.test/transport-fixture/pipelines"}}',true);
INSERT INTO projects (id,organization_id,name,slug,pipeline_backend_data_source_id,pipeline_backend_repo,pipeline_backend_tracked_branch,pipeline_backend_pipeline_dir)
SELECT id,10,slug,slug,81264,'https://gitlab.example.test/transport-fixture/pipelines',slug,slug
FROM (VALUES (81269,'remote-fixture-gitlab-rest'),(81270,'remote-fixture-gitlab-modern'),(81271,'remote-fixture-gitlab-legacy')) AS fixture(id,slug);
INSERT INTO pipeline_specs (id,project_id,slug,spec_jsonb,source_path,source_ref,last_applied_commit)
SELECT id,id,'pipe','{}',slug || '/pipe.yml','refs/heads/' || slug,repeat('a',40) FROM projects WHERE id BETWEEN 81269 AND 81271;
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,81260,'resource','projects',81269),(10,19,NULL,81260,'resource','projects',81270),
       (10,NULL,15,81260,'resource','projects',81271),(10,19,NULL,81261,'resource','datasources',81264),
       (10,NULL,15,81261,'resource','datasources',81264);
`)
	require.NoError(t, err)
	baseActors, baseRecords := len(audit.actors), len(audit.records)
	t.Cleanup(func() {
		audit.actors = audit.actors[:baseActors]
		audit.records = audit.records[:baseRecords]
		_, err := db.Exec(context.WithoutCancel(ctx), `
DELETE FROM river_job WHERE kind='project_git_cleanup' AND args->>'project_slug' LIKE 'remote-fixture-%';
DELETE FROM authorization_scoped_grants WHERE role_id IN (81260,81261);
DELETE FROM projects WHERE id BETWEEN 81261 AND 81271;
DELETE FROM data_sources WHERE id BETWEEN 81260 AND 81264;
DELETE FROM github_app_repositories WHERE id=81263;
DELETE FROM github_app_installations WHERE id=81263;
DELETE FROM organization_gitlab_connections WHERE id=81264;
DELETE FROM credentials WHERE id IN (81260,81264);
DELETE FROM roles WHERE id IN (81260,81261);
`)
		require.NoError(t, err)
	})
	updated, err := db.Exec(ctx, `
UPDATE mcp_oauth_grants SET operation_scope_keys = array_remove(operation_scope_keys, $2::text)
WHERE grant_id=(SELECT grant_id FROM mcp_oauth_credentials WHERE credential_hash=$1)`,
		oauthflow.HashState(withoutCleanup),
		authorization.DelegationScopeKey(authorization.SourceDelegatedUser, authorization.OperationCleanupDeletedProjectRemoteFiles))
	require.NoError(t, err)
	require.EqualValues(t, 1, updated.RowsAffected())
	server.WithProjectGitCleanupExecution(true)
	t.Cleanup(func() { server.WithProjectGitCleanupExecution(false) })
	modern := newMCPFixtureCallForVersion(t, server, tokens, "2026-07-28")
	legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
	args := func(project string) string {
		return fmt.Sprintf(`{"path":{"project_slug":%q},"query":{"cleanup_remote":true}}`, project)
	}
	const projects = "/organizations/first/projects/"
	const remoteQuery = "?cleanup_remote=true"

	request(t, http.MethodDelete, projects+"remote-fixture-no-scope"+remoteQuery, withoutCleanup, "", http.StatusForbidden)
	requireMCPErrorCode(t, modern(withoutCleanup, "delete_project", args("remote-fixture-no-scope"), http.StatusOK), "AUTH_FORBIDDEN")
	require.Empty(t, audit.actors[baseActors:])

	request(t, http.MethodDelete, projects+"remote-fixture-rest"+remoteQuery, user, "", http.StatusNoContent)
	require.JSONEq(t, "{}", mcpStructuredResult(t, modern(user, "delete_project", args("remote-fixture-modern"), http.StatusOK)))
	require.JSONEq(t, "{}", mcpStructuredResult(t, legacy(machine, "delete_project", args("remote-fixture-legacy"), http.StatusOK)))
	require.Equal(t, []model.EventActor{model.UserEventActor("member"), model.UserEventActor("member"), model.APIKeyEventActor("worker")}, audit.actors[baseActors:])

	_, err = db.Exec(ctx, "UPDATE github_app_installations SET suspended_at=now() WHERE id=81263")
	require.NoError(t, err)
	require.Contains(t, request(t, http.MethodDelete, projects+"remote-fixture-managed-rest"+remoteQuery, user, "", http.StatusUnprocessableEntity), "PROJECT_REMOTE_CLEANUP_UNAVAILABLE")
	requireMCPErrorCode(t, modern(user, "delete_project", args("remote-fixture-managed-modern"), http.StatusOK), "MCP_CAPABILITY_UNAVAILABLE")
	_, err = db.Exec(ctx, "UPDATE github_app_installations SET suspended_at=NULL WHERE id=81263")
	require.NoError(t, err)
	request(t, http.MethodDelete, projects+"remote-fixture-managed-rest"+remoteQuery, user, "", http.StatusNoContent)
	require.JSONEq(t, "{}", mcpStructuredResult(t, modern(user, "delete_project", args("remote-fixture-managed-modern"), http.StatusOK)))
	require.JSONEq(t, "{}", mcpStructuredResult(t, legacy(machine, "delete_project", args("remote-fixture-managed-legacy"), http.StatusOK)))
	require.Equal(t, []model.EventActor{model.UserEventActor("member"), model.UserEventActor("member"), model.APIKeyEventActor("worker")},
		audit.actors[baseActors+3:])

	require.Contains(t, request(t, http.MethodDelete, projects+"remote-fixture-gitlab-rest"+remoteQuery, user, "", http.StatusUnprocessableEntity), "PROJECT_REMOTE_CLEANUP_UNAVAILABLE")
	requireMCPErrorCode(t, modern(user, "delete_project", args("remote-fixture-gitlab-modern"), http.StatusOK), "MCP_CAPABILITY_UNAVAILABLE")
	_, err = db.Exec(ctx, "UPDATE credential_oauth_grants SET scopes=ARRAY['api','write_repository'] WHERE credential_id=81264")
	require.NoError(t, err)
	request(t, http.MethodDelete, projects+"remote-fixture-gitlab-rest"+remoteQuery, user, "", http.StatusNoContent)
	require.JSONEq(t, "{}", mcpStructuredResult(t, modern(user, "delete_project", args("remote-fixture-gitlab-modern"), http.StatusOK)))
	require.JSONEq(t, "{}", mcpStructuredResult(t, legacy(machine, "delete_project", args("remote-fixture-gitlab-legacy"), http.StatusOK)))
	require.Equal(t, []model.EventActor{model.UserEventActor("member"), model.UserEventActor("member"), model.APIKeyEventActor("worker")},
		audit.actors[baseActors+6:])

	_, err = db.Exec(ctx, "DELETE FROM authorization_scoped_grants WHERE role_id=81261 AND member_id=19")
	require.NoError(t, err)
	requireMCPErrorCode(t, modern(user, "delete_project", args("remote-fixture-no-source-access"), http.StatusOK), "AUTH_FORBIDDEN")
	request(t, http.MethodDelete, projects+"remote-fixture-no-source-access"+remoteQuery, user, "", http.StatusForbidden)

	var remaining []string
	require.NoError(t, db.QueryRow(ctx, "SELECT array_agg(slug ORDER BY slug) FROM projects WHERE id BETWEEN 81261 AND 81265").Scan(&remaining))
	require.Equal(t, []string{"remote-fixture-no-scope", "remote-fixture-no-source-access"}, remaining)
	var exact int
	require.NoError(t, db.QueryRow(ctx, `
SELECT count(*) FROM river_job job JOIN queued_delegated_authorizations binding ON binding.cleanup_job_id=job.id
WHERE job.kind='project_git_cleanup' AND job.queue='project_git_cleanup_delegated'
  AND job.args->>'project_slug' IN ('remote-fixture-rest','remote-fixture-modern','remote-fixture-legacy')
  AND CASE WHEN job.args->>'project_slug'='remote-fixture-rest'
    THEN job.args #>> '{actor,mcp_client_fingerprint}' IS NULL
    ELSE job.args #>> '{actor,mcp_client_fingerprint}' ~ '^[0-9a-f]{24}$' END
  AND job.args #>> '{provider,provider}' = CASE job.args->>'project_slug'
    WHEN 'remote-fixture-rest' THEN 'git' WHEN 'remote-fixture-modern' THEN 'github' WHEN 'remote-fixture-legacy' THEN 'gitlab' END
  AND job.args->>'data_source_slug'='remote-fixture-source-' || (job.args #>> '{provider,provider}')
  AND job.args #>> '{files,0,path}'=(job.args->>'project_slug') || '/pipe.yml'
  AND binding.target_id='projects:' || binding.project_id AND binding.additional_targets_digest <> ''`).Scan(&exact))
	require.Equal(t, 3, exact)
	require.NoError(t, db.QueryRow(ctx, `
SELECT count(*) FROM river_job job JOIN queued_delegated_authorizations binding ON binding.cleanup_job_id=job.id
WHERE job.kind='project_git_cleanup' AND job.queue='project_git_cleanup_delegated'
  AND job.args->>'project_slug' LIKE 'remote-fixture-managed-%'
  AND job.args->>'data_source_slug'='remote-fixture-managed-github'
  AND job.args #>> '{provider,github_installation_id}'='91263'
  AND job.args #>> '{provider,github_account_id}'='91264'
  AND job.args #>> '{provider,provider_repository_id}'='91265'
  AND job.args #>> '{provider,github_repository_name}'='transport-fixture/pipelines'
  AND binding.target_id='projects:' || binding.project_id AND binding.additional_targets_digest <> ''`).Scan(&exact))
	require.Equal(t, 3, exact)
	require.NoError(t, db.QueryRow(ctx, `
SELECT count(*) FROM river_job job JOIN queued_delegated_authorizations binding ON binding.cleanup_job_id=job.id
WHERE job.kind='project_git_cleanup' AND job.queue='project_git_cleanup_gitlab_delegated'
  AND job.args->>'project_slug' LIKE 'remote-fixture-gitlab-%'
  AND job.args->>'data_source_slug'='remote-fixture-managed-gitlab'
  AND job.args #>> '{provider,gitlab_account_id}'='91266'
  AND job.args #>> '{provider,provider_repository_id}'='91267'
  AND binding.target_id='projects:' || binding.project_id AND binding.additional_targets_digest <> ''`).Scan(&exact))
	require.Equal(t, 3, exact)
}
