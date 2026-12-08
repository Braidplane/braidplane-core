package e2e

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

func TestDeletedProjectCleanupRechecksExactClaimAndLiveAuthority(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	ctx := t.Context()
	pool := e2edb.OpenIsolatedPostgresPool(t, "deleted project cleanup authority")
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback(context.WithoutCancel(ctx)) })
	exec := func(statement string, args ...any) {
		t.Helper()
		_, err := tx.Exec(ctx, statement, args...)
		require.NoError(t, err)
	}
	exec(`
INSERT INTO organizations (id, name, slug) VALUES (81250, 'Cleanup tenant', 'cleanup-tenant');
INSERT INTO projects (id, organization_id, name, slug) VALUES (81250, 81250, 'Original', 'project');
INSERT INTO roles (id, organization_id, name, slug) VALUES (81250, 81250, 'Baseline', 'cleanup-base'),
    (81251, 81250, 'Project delete', 'cleanup-delete'), (81252, 81250, 'Read source', 'cleanup-read');
INSERT INTO users (id, slug, email, role, verified_at)
VALUES (81250, 'cleanup-user', 'cleanup@example.test', 'user', now());
INSERT INTO organization_members (id, organization_id, user_id, role_id) VALUES (81250, 81250, 81250, 81250);
INSERT INTO api_keys (id, organization_id, name, slug, token_hash, token_prefix, role_id)
VALUES (81250, 81250, 'Cleanup', 'cleanup-key', 'fixture-cleanup-key', 'cleanup', 81250);
INSERT INTO credentials (id, organization_id, slug, kind, credential_type, status, encrypted_payload)
VALUES (81250, 81250, 'cleanup-credential', 'static_secret', 'git', 'active', 'synthetic'::bytea);
INSERT INTO data_sources (id, organization_id, credential_id, slug, name, type, config, is_active)
VALUES (81250, 81250, 81250, 'cleanup-source', 'Cleanup source', 'git', '{}', true),
       (81257, 81250, 81250, 'cleanup-other-source', 'Other cleanup source', 'git', '{}', true);
UPDATE projects SET pipeline_backend_data_source_id=81250 WHERE id=81250;
INSERT INTO permissions (resource, action) VALUES ('projects','delete'), ('datasources','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id, permission_id) SELECT 81251, id FROM permissions WHERE (resource, action) = ('projects','delete');
INSERT INTO role_permissions (role_id, permission_id) SELECT 81252, id FROM permissions WHERE (resource, action) = ('datasources','read');
INSERT INTO authorization_scoped_grants (organization_id, member_id, api_key_id, role_id, scope, target_kind, target_id)
VALUES (81250, 81250, NULL, 81251, 'resource', 'projects', 81250), (81250, NULL, 81250, 81251, 'project', 'projects', 81250),
    (81250, 81250, NULL, 81252, 'resource', 'datasources', 81250), (81250, NULL, 81250, 81252, 'resource', 'datasources', 81250),
    (81250, 81250, NULL, 81252, 'resource', 'datasources', 81257), (81250, NULL, 81250, 81252, 'resource', 'datasources', 81257);
`)
	const (
		operation = authorization.OperationCleanupDeletedProjectRemoteFiles
		issuer    = "https://issuer.example.test"
		audience  = "https://resource.example.test"
		source    = slug.Slug("cleanup-source")
	)
	org := slug.Slug("cleanup-tenant")
	additional := authorization.Input{Action: model.Read, Resource: model.ResourceDataSources, Target: model.AuthorizationTarget{Kind: "datasources", Slug: source}}
	request := model.ProjectGitCleanupArgs{
		OrganizationSlug: org, ProjectSlug: "project", DataSourceSlug: source, SourceID: 81250, Delegated: true,
		Files: []model.ProjectGitCleanupFile{{Path: "pipelines/example.yml"}},
	}
	var jobs []struct {
		claim authorization.DeletedProjectCleanupClaim
		input authorization.Input
	}
	for _, principal := range []authorization.DelegatedPrincipal{
		{Organization: org, User: "cleanup-user", PrincipalID: "member:81250"},
		{Organization: org, APIKey: "cleanup-key", PrincipalID: "api_key:81250"},
	} {
		input := authorization.QueuedActorInput(authorization.Input{
			OrgSlug: &org, Operation: operation, Action: model.Delete, Resource: model.ResourceProjects,
			Target: model.AuthorizationTarget{Kind: "projects", Slug: request.ProjectSlug, ProjectSlug: request.ProjectSlug},
		}, principal.EventActor())
		scope := authorization.DelegationScopeKey(input.Source, operation)
		require.NotEmpty(t, scope)
		require.NotEqual(t, authorization.DelegationScopeKey(input.Source, "deleteProject"), scope)
		var grantID int64
		hash := strings.Repeat("a", 64)
		if principal.User != "" {
			require.NoError(t, tx.QueryRow(ctx, `
INSERT INTO mcp_oauth_grants (issuer, audience, client_id, member_id, authentication_version, operation_scope_keys, expires_at)
SELECT $1, $2, 'cleanup-user-client', 81250, authentication_version, ARRAY[$3::text], now() + interval '1 hour' FROM users WHERE id=81250
RETURNING grant_id`, issuer, audience, scope).Scan(&grantID))
		} else {
			hash = strings.Repeat("b", 64)
			exec(`
INSERT INTO mcp_oauth_machine_clients (issuer, audience, client_id, client_secret_hash, api_key_id, api_key_token_hash, operation_scope_keys, expires_at)
VALUES ($1, $2, 'cleanup-machine', repeat('c',64), 81250, 'fixture-cleanup-key', ARRAY[$3::text], now()+interval '1 hour')`, issuer, audience, scope)
			require.NoError(t, tx.QueryRow(ctx, `
INSERT INTO mcp_oauth_grants (issuer, audience, client_id, machine_client_id, operation_scope_keys, expires_at)
VALUES ($1, $2, 'cleanup-machine', 'cleanup-machine', ARRAY[$3::text], now()+interval '1 hour') RETURNING grant_id`, issuer, audience, scope).Scan(&grantID))
		}
		exec(`
INSERT INTO mcp_oauth_credentials (credential_hash, grant_id, kind, redirect_uri, challenge, expires_at)
VALUES ($1, $2, 'access', '', '', now()+interval '1 hour')`, hash, grantID)
		claim := authorization.DeletedProjectCleanupClaim{Attempt: 1}
		require.NoError(t, tx.QueryRow(ctx, `
INSERT INTO river_job (kind, queue, args, state, attempt, max_attempts, attempted_at)
VALUES ('project_git_cleanup', 'project_git_cleanup_delegated', $1::jsonb, 'running', 1, 3, now())
RETURNING id, attempted_at`, request).Scan(&claim.JobID, &claim.AttemptedAt))
		delegated := authorization.WithDelegatedPrincipal(ctx, principal, []string{scope}, func(context.Context, postgres.DBTX) error { return nil })
		delegated = authorization.WithDelegatedCredential(delegated, grantID, issuer, audience, hash)
		changed := request
		changed.ProjectSlug = "unrelated"
		require.ErrorIs(t, authorization.SaveQueuedDelegation(delegated, tx, claim.JobID, input, changed, additional), authorization.ErrQueuedDelegationDenied)
		exec("UPDATE river_job SET args=$1::jsonb WHERE id=$2", changed, claim.JobID)
		require.ErrorIs(t, authorization.SaveQueuedDelegation(delegated, tx, claim.JobID, input, changed, additional), authorization.ErrQueuedDelegationDenied)
		changed = request
		changed.DataSourceSlug, changed.SourceID = "cleanup-other-source", 81257
		exec("UPDATE river_job SET args=$1::jsonb WHERE id=$2", changed, claim.JobID)
		require.ErrorIs(t, authorization.SaveQueuedDelegation(delegated, tx, claim.JobID, input, changed, additional), authorization.ErrQueuedDelegationDenied)
		wrongTarget := additional
		wrongTarget.Target.Slug = changed.DataSourceSlug
		require.ErrorIs(t, authorization.SaveQueuedDelegation(delegated, tx, claim.JobID, input, changed, wrongTarget), authorization.ErrQueuedDelegationDenied)
		exec("UPDATE river_job SET args=$1::jsonb WHERE id=$2", request, claim.JobID)
		require.NoError(t, authorization.SaveQueuedDelegation(delegated, tx, claim.JobID, input, request, additional))
		require.ErrorIs(t, authorization.CheckQueuedDeletedProjectCleanup(ctx, tx, claim, input, request), authorization.ErrQueuedAuthorityLost)
		jobs = append(jobs, struct {
			claim authorization.DeletedProjectCleanupClaim
			input authorization.Input
		}{claim, input})
	}
	exec("DELETE FROM projects WHERE id=81250")
	for _, job := range jobs {
		require.NoError(t, authorization.CheckQueuedDeletedProjectCleanup(ctx, tx, job.claim, job.input, request))
		changed := request
		changed.Files = []model.ProjectGitCleanupFile{{Path: "pipelines/unrelated.yml"}}
		require.ErrorIs(t, authorization.CheckQueuedDeletedProjectCleanup(ctx, tx, job.claim, job.input, changed), authorization.ErrQueuedDelegationDenied)
		stale := job.claim
		stale.AttemptedAt = stale.AttemptedAt.Add(time.Second)
		require.ErrorIs(t, authorization.CheckQueuedDeletedProjectCleanup(ctx, tx, stale, job.input, request), authorization.ErrQueuedAuthorityLost)
	}
	checkDenied := func() {
		t.Helper()
		for _, job := range jobs {
			require.ErrorIs(t, authorization.CheckQueuedDeletedProjectCleanup(ctx, tx, job.claim, job.input, request), authorization.ErrQueuedAuthorityLost)
		}
	}
	exec("SAVEPOINT replacement")
	exec("INSERT INTO projects (id, organization_id, name, slug) VALUES (81251, 81250, 'Replacement', 'project')")
	checkDenied()
	exec("ROLLBACK TO SAVEPOINT replacement")
	exec("SAVEPOINT changed_job")
	exec("UPDATE river_job SET args = jsonb_set(args, '{files,0,path}', '\"pipelines/changed.yml\"') WHERE kind='project_git_cleanup'")
	checkDenied()
	exec("ROLLBACK TO SAVEPOINT changed_job")
	exec("SAVEPOINT removed_role")
	exec("DELETE FROM authorization_scoped_grants WHERE organization_id=81250 AND target_kind='projects'")
	checkDenied()
	exec("ROLLBACK TO SAVEPOINT removed_role")
	exec("SAVEPOINT removed_source_permission")
	exec("DELETE FROM authorization_scoped_grants WHERE organization_id=81250 AND target_kind='datasources'")
	checkDenied()
	exec("ROLLBACK TO SAVEPOINT removed_source_permission")
	exec("UPDATE mcp_oauth_grants SET revoked_at=now() WHERE member_id=81250")
	exec("UPDATE mcp_oauth_machine_clients SET revoked_at=now() WHERE client_id='cleanup-machine'")
	checkDenied()
}
