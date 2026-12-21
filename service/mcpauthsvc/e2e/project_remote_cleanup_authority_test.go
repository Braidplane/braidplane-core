package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/clock"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/queue"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
	requestrepo "github.com/Braidplane/braidplane-core/postgres/executionrequests"
	"github.com/Braidplane/braidplane-core/postgres/projects"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/eventrecorder"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
	"github.com/Braidplane/braidplane-core/service/projectssvc"
	"github.com/Braidplane/braidplane-core/service/worker"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	"github.com/Braidplane/braidplane-core/service/worker/producer"
)

func TestDeletedProjectCleanupRechecksExactClaimAndLiveAuthority(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	for _, kind := range []model.DataSourceType{model.DataSourceTypeGit, model.DataSourceTypeGithub, model.DataSourceTypeGitlab} {
		t.Run(kind.String(), func(t *testing.T) {
			checkDeletedProjectCleanupAuthority(t, kind, false)
		})
	}
	t.Run("managed GitHub", func(t *testing.T) {
		checkDeletedProjectCleanupAuthority(t, model.DataSourceTypeGithub, true)
	})
	t.Run("managed GitLab", func(t *testing.T) {
		checkDeletedProjectCleanupAuthority(t, model.DataSourceTypeGitlab, true)
	})
}

func checkDeletedProjectCleanupAuthority(t *testing.T, kind model.DataSourceType, managed bool) {
	t.Helper()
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
	var userContext context.Context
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
		if principal.User != "" {
			userContext = delegated
		}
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
	const replacement = "INSERT INTO projects (id, organization_id, name, slug) VALUES (81251, 81250, 'Replacement', $1)"
	_, err = tx.Exec(ctx, replacement, "project")
	require.True(t, postgres.IsUniqueViolation(err, "uq_projects_org_slug"), "%v", err)
	exec("ROLLBACK TO SAVEPOINT replacement")
	exec(replacement, "new-project")
	for _, job := range jobs {
		require.NoError(t, authorization.CheckQueuedDeletedProjectCleanup(ctx, tx, job.claim, job.input, request))
		changed := request
		changed.ProjectSlug = "new-project"
		require.ErrorIs(t, authorization.CheckQueuedDeletedProjectCleanup(ctx, tx, job.claim, job.input, changed), authorization.ErrQueuedDelegationDenied)
	}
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

	exec(`
UPDATE mcp_oauth_grants SET revoked_at=NULL WHERE member_id=81250;
INSERT INTO credentials (id, organization_id, slug, kind, credential_type, status, encrypted_payload)
VALUES (81251, 81250, 'cleanup-git-credential', 'static_secret', 'git', 'active', 'synthetic'::bytea);
INSERT INTO data_sources (id, organization_id, credential_id, slug, name, type, config, is_active)
VALUES (81251, 81250, 81251, 'cleanup-git-source', 'Git source', 'git', '{"repo_url":"https://git.example.test/fixture/pipelines.git","default_branch":"main"}', true);
INSERT INTO projects (id, organization_id, name, slug, pipeline_backend_data_source_id, pipeline_backend_repo,
    pipeline_backend_tracked_branch, pipeline_backend_pipeline_dir)
VALUES (81252, 81250, 'Service project', 'service-project', 81251, 'https://git.example.test/fixture/pipelines.git', 'main', 'pipelines');
INSERT INTO pipeline_specs (id, project_id, slug, spec_jsonb, source_path, source_ref, last_applied_commit, deleted_at)
VALUES (81252, 81252, 'pipe', '{}', 'outside/pipe.yml', 'refs/heads/main', repeat('a',40), NULL),
    (81253, 81252, 'archived', '{}', 'pipelines/archived.yml', 'refs/heads/main', repeat('a',40), now());
INSERT INTO authorization_scoped_grants (organization_id, member_id, role_id, scope, target_kind, target_id)
VALUES (81250, 81250, 81251, 'resource', 'projects', 81252), (81250, 81250, 81252, 'resource', 'datasources', 81251);
`)
	require.NoError(t, tx.Commit(ctx))
	t.Run("deletion and its exact cleanup job commit together", func(t *testing.T) {
		checkProjectGitCleanupAdmission(t, pool, userContext, org, kind, managed)
	})
}

type availableProjectGitCleanupExecutor struct {
	pipelinegit.RemoteSourceExecutor
	execute         func(context.Context, authorization.DeletedProjectCleanupClaim, model.ProjectGitCleanupArgs) error
	disabledSource  model.DataSourceType
	disabledManaged bool
}

func (availableProjectGitCleanupExecutor) SupportsDelegatedProjectGitCleanup() bool { return true }

func (e availableProjectGitCleanupExecutor) SupportsDelegatedProjectGitCleanupSource(kind model.DataSourceType, managed bool) bool {
	return kind != e.disabledSource && (!managed || !e.disabledManaged)
}

func (e *availableProjectGitCleanupExecutor) ExecuteDelegatedProjectGitCleanup(ctx context.Context, claim authorization.DeletedProjectCleanupClaim, args model.ProjectGitCleanupArgs) error {
	if e.execute == nil {
		return fmt.Errorf("unexpected fixture cleanup dispatch")
	}
	return e.execute(ctx, claim, args)
}

type failedCleanupAuditProducer struct {
	producer.EventProducer
	err error
}

func (p failedCleanupAuditProducer) EnqueueRequired(context.Context, postgres.DBTX, slug.Slug, model.EventActor, eventrecorder.Event) (producer.EventRecordJob, error) {
	return producer.EventRecordJob{}, p.err
}

func checkProjectGitCleanupAdmission(t *testing.T, pool *pgxpool.Pool, ctx context.Context, org slug.Slug, kind model.DataSourceType, managed bool) {
	t.Helper()
	client, err := queue.NewEnqueueOnly(pool)
	require.NoError(t, err)
	enqueuer := queue.NewEnqueuer(client)
	gitJobs, err := producer.NewPipelineGitProducer(enqueuer)
	require.NoError(t, err)
	audit, err := producer.NewEventProducer(enqueuer, clock.New())
	require.NoError(t, err)
	newService := func(audit producer.EventProducer, opts ...projectssvc.Option) projectssvc.Service {
		return projectssvc.New(postgres.NewTransactionManager(pool), projects.NewRepository(), nil, nil, nil, nil, gitJobs, nil, audit, opts...)
	}
	const project = slug.Slug("service-project")
	options := model.DeleteProjectOptions{CleanupRemote: true}
	actor := authorization.DelegatedActor(ctx)
	assertNoDeletion := func() {
		t.Helper()
		var projectExists bool
		var jobCount int
		require.NoError(t, pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM projects WHERE id=81252), count(*)
FROM river_job WHERE kind='project_git_cleanup' AND args->>'project_slug'=$1`, project).Scan(&projectExists, &jobCount))
		require.True(t, projectExists)
		require.Zero(t, jobCount)
	}
	require.Error(t, newService(audit).DeleteProject(ctx, org, project, options, actor))
	assertNoDeletion()
	remote := &availableProjectGitCleanupExecutor{}
	useExecutor := projectssvc.WithRemotePipelineBackendExecution(remote, 1024)
	svc := newService(audit, useExecutor)
	require.ErrorIs(t, svc.DeleteProject(ctx, org, project, options, actor), authorization.ErrQueuedDelegationDenied)
	assertNoDeletion()
	managedGitHub := managed && kind == model.DataSourceTypeGithub
	managedGitLab := managed && kind == model.DataSourceTypeGitlab
	var fixture projectCleanupGitFixture
	var gitLabProvider *projectCleanupGitLabFixture
	switch {
	case managedGitHub:
		fixture = projectCleanupGitFixture{
			base: strings.Repeat("a", 40), remote: "github.com/fixture-cleanup/pipelines",
			credentialID: 81251, credentialSlug: "cleanup-git-credential",
		}
		_, err = pool.Exec(ctx, `
UPDATE data_sources SET type='github', config='{"repository":{"id":"942","name":"pipelines","full_name":"fixture-cleanup/pipelines","web_url":"https://github.com/fixture-cleanup/pipelines"}}' WHERE id=81251;
UPDATE projects SET pipeline_backend_repo='github.com/fixture-cleanup/pipelines' WHERE id=81252;
INSERT INTO github_app_installations (id, organization_id, installation_id, account_id, account_login, account_type, repository_selection)
VALUES (81251,81250,932,922,'fixture-cleanup','Organization','selected');
INSERT INTO github_app_repositories (id, organization_id, installation_id, repository_id, full_name, owner_login, name, removed_at)
VALUES (81251,81250,81251,942,'fixture-cleanup/pipelines','fixture-cleanup','pipelines',now());`)
		require.NoError(t, err)
	case managedGitLab:
		fixture = projectCleanupGitFixture{
			base: strings.Repeat("a", 40), remote: "https://gitlab.example.test/fixture-cleanup/pipelines.git",
			credentialID: 81251, credentialSlug: "cleanup-git-credential",
		}
		_, err = pool.Exec(ctx, `
UPDATE credentials SET kind='oauth2_grant', status='pending', credential_type=NULL, encrypted_payload=NULL WHERE id=81251;
INSERT INTO organization_gitlab_connections (id, organization_id, credential_id) VALUES (81251,81250,81251);
UPDATE data_sources SET type='gitlab', organization_gitlab_connection_id=81251,
    config='{"repository":{"id":"942","name":"pipelines","full_name":"fixture-cleanup/pipelines","web_url":"https://gitlab.example.test/fixture-cleanup/pipelines"}}' WHERE id=81251;
UPDATE projects SET pipeline_backend_repo='https://gitlab.example.test/fixture-cleanup/pipelines' WHERE id=81252;`)
		require.NoError(t, err)
		gitLabProvider = &projectCleanupGitLabFixture{}
		fixture.stack = datasourcee2e.NewStack(t, pool, credentialssvc.ProviderRegistry{"gitlab": gitLabProvider})
		owner := credentialssvc.CredentialOwner{Kind: credentialssvc.CredentialOwnerKindOrganizationGitLab, OrgSlug: org}
		install, err := fixture.stack.Credentials.StartOAuthInstall(ctx, credentialssvc.StartOAuthInstallParams{
			Owner: owner, Provider: "gitlab", Intent: credentialssvc.OAuthInstallIntentCreate, IncludeWriteScopes: true,
		})
		require.NoError(t, err)
		_, err = fixture.stack.Credentials.CompleteOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{
			Provider: "gitlab", State: install.State, Code: "synthetic-cleanup-code",
		})
		require.NoError(t, err)
		_, err = pool.Exec(ctx, `
UPDATE data_sources SET is_active=true WHERE id=81251;
UPDATE credential_oauth_grants SET scopes=ARRAY['read_api','write_repository'] WHERE credential_id=81251;`)
		require.NoError(t, err)
	default:
		fixture = newProjectCleanupGitFixture(t, ctx, pool, org, kind)
	}
	_, err = pool.Exec(ctx, "UPDATE pipeline_specs SET source_path='pipelines/pipe.yml', last_applied_commit=$1 WHERE id=81252", fixture.base)
	require.NoError(t, err)
	remote.disabledSource = kind
	require.ErrorIs(t, svc.DeleteProject(ctx, org, project, options, actor), projectssvc.ErrDelegatedProjectGitCleanupUnavailable)
	assertNoDeletion()
	remote.disabledSource = model.DataSourceTypeUnknown
	switch {
	case managedGitHub:
		require.ErrorIs(t, svc.DeleteProject(ctx, org, project, options, actor), projectssvc.ErrDelegatedProjectGitCleanupUnavailable)
		assertNoDeletion()
		_, err = pool.Exec(ctx, "UPDATE github_app_repositories SET removed_at=NULL WHERE id=81251")
		require.NoError(t, err)
	case managedGitLab:
		require.ErrorIs(t, svc.DeleteProject(ctx, org, project, options, actor), projectssvc.ErrDelegatedProjectGitCleanupUnavailable)
		assertNoDeletion()
		_, err = pool.Exec(ctx, "UPDATE credential_oauth_grants SET scopes=ARRAY['read_user','api','write_repository'] WHERE credential_id=81251")
		require.NoError(t, err)
	case kind != model.DataSourceTypeGit:
		for _, field := range []string{"repository", "RePoSITORY", "repoſitory"} {
			_, err := pool.Exec(ctx, `UPDATE data_sources SET config=config || jsonb_build_object($1::text, '{"id":"42"}'::jsonb) WHERE id=81251`, field)
			require.NoError(t, err)
			require.ErrorIs(t, svc.DeleteProject(ctx, org, project, options, actor), projectssvc.ErrDelegatedProjectGitCleanupUnavailable)
			assertNoDeletion()
			_, err = pool.Exec(ctx, "UPDATE data_sources SET config=config-$1::text WHERE id=81251", field)
			require.NoError(t, err)
		}
	}
	if managed {
		remote.disabledManaged = true
		require.ErrorIs(t, svc.DeleteProject(ctx, org, project, options, actor), projectssvc.ErrDelegatedProjectGitCleanupUnavailable)
		assertNoDeletion()
		remote.disabledManaged = false
	}
	auditFailure := fmt.Errorf("synthetic required audit failure")
	require.ErrorIs(t, newService(failedCleanupAuditProducer{err: auditFailure}, useExecutor).DeleteProject(ctx, org, project, options, actor), auditFailure)
	assertNoDeletion()
	require.NoError(t, svc.DeleteProject(ctx, org, project, options, actor))

	var args jobs.ProjectGitCleanupArgs
	var claim authorization.DeletedProjectCleanupClaim
	claim.Attempt = 1
	require.NoError(t, pool.QueryRow(ctx, `UPDATE river_job SET state='running', attempt=1, attempted_at=now()
WHERE kind='project_git_cleanup' AND args->>'project_slug'=$1 RETURNING id, attempted_at, args`, project).Scan(&claim.JobID, &claim.AttemptedAt, &args))
	require.Equal(t, jobs.ProjectGitCleanupArgs{
		OrganizationSlug: org, ProjectSlug: project, DataSourceSlug: "cleanup-git-source", SourceID: 81251, CredentialID: fixture.credentialID,
		ConnectionRevision: args.ConnectionRevision, Provider: args.Provider, Repository: fixture.remote,
		Branch: "main", PipelineDir: "pipelines", Actor: actor, Delegated: true,
		Files: []model.ProjectGitCleanupFile{{PipelineSlug: "pipe", Path: "pipelines/pipe.yml", Commit: fixture.base}},
	}, args)
	require.Equal(t, kind.String(), args.Provider.Provider)
	if managedGitHub {
		require.EqualValues(t, 932, args.Provider.GitHubInstallationID)
		require.EqualValues(t, 922, args.Provider.GitHubAccountID)
		require.Equal(t, "942", args.Provider.ProviderRepositoryID)
		require.Equal(t, "fixture-cleanup/pipelines", args.Provider.GitHubRepositoryName)
	} else if managedGitLab {
		require.Equal(t, "922", args.Provider.GitLabAccountID)
		require.Equal(t, "942", args.Provider.ProviderRepositoryID)
	}
	require.Len(t, args.Provider.ConfigDigest, 64)
	require.True(t, strings.HasPrefix(args.Provider.CredentialVersion, fixture.credentialSlug.String()+"/"))
	input := authorization.QueuedActorInput(authorization.Input{
		OrgSlug: &org, Operation: authorization.OperationCleanupDeletedProjectRemoteFiles, Action: model.Delete, Resource: model.ResourceProjects,
		Target: model.AuthorizationTarget{Kind: "projects", Slug: project, ProjectSlug: project},
	}, actor)
	require.NoError(t, authorization.CheckQueuedDeletedProjectCleanup(ctx, pool, claim, input, model.ProjectGitCleanupArgs(args)))
	t.Run("isolated cleanup validates exact lease and live authority", func(t *testing.T) {
		checkIsolatedProjectGitCleanup(t, ctx, pool, claim, args)
	})
	if !managed {
		t.Run("isolated worker removes only the owned file", func(t *testing.T) {
			fixture.run(t, ctx, pool, claim, args)
		})
	}
	t.Run("worker rechecks saved authority at dispatch", func(t *testing.T) {
		var resolver datasourcessvc.Service
		if gitLabProvider != nil {
			resolver = fixture.stack.Service(t, nil)
		}
		checkProjectGitCleanupWorker(t, ctx, pool, claim, args, resolver, gitLabProvider)
	})
}

func checkIsolatedProjectGitCleanup(t *testing.T, ctx context.Context, pool *pgxpool.Pool, claim authorization.DeletedProjectCleanupClaim, args jobs.ProjectGitCleanupArgs) {
	t.Helper()
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback(context.WithoutCancel(ctx)) })
	exec := func(statement string, args ...any) {
		t.Helper()
		_, err := tx.Exec(ctx, statement, args...)
		require.NoError(t, err)
	}
	exec(`
CREATE ROLE fixture_cleanup_executor NOLOGIN;
GRANT USAGE ON SCHEMA public TO fixture_cleanup_executor;
GRANT EXECUTE ON FUNCTION public.claimed_project_git_cleanup_authorization(uuid,uuid,bigint,integer,timestamptz,jsonb,text,text)
TO fixture_cleanup_executor;
`)
	payload, err := json.Marshal(args)
	require.NoError(t, err)
	target := requestrepo.ProjectGitCleanupClaim{JobID: claim.JobID, Attempt: claim.Attempt, AttemptedAt: claim.AttemptedAt, Args: payload}
	var credentialAt time.Time
	var credentialSlug string
	require.NoError(t, tx.QueryRow(ctx, "SELECT updated_at, slug FROM credentials WHERE id=$1", args.CredentialID).Scan(&credentialAt, &credentialSlug))
	request, duplicate, lease := uuid.New(), uuid.New(), uuid.New()
	kind := "delegated_project_git_cleanup"
	if args.Provider.GitLabAccountID != "" {
		kind = "delegated_project_gitlab_cleanup"
	}
	exec(`INSERT INTO execution_requests (id, organization_id, kind, request_ciphertext, deadline_at, expires_at)
VALUES ($1, 81250, $3, 'synthetic', now() + interval '1 hour', now() + interval '2 hours'),
       ($2, 81250, $3, 'synthetic', now() + interval '1 hour', now() + interval '2 hours')`, request.UUID, duplicate.UUID, kind)
	if args.Provider.GitLabAccountID != "" {
		exec("SAVEPOINT old_executor")
		var count int
		require.NoError(t, tx.QueryRow(ctx, "SELECT count(*) FROM public.claim_execution_request($1)", request.UUID).Scan(&count))
		require.Zero(t, count)
		require.NoError(t, tx.QueryRow(ctx, "SELECT count(*) FROM public.claim_next_execution_request()").Scan(&count))
		require.Zero(t, count)
		require.NoError(t, tx.QueryRow(ctx, "SELECT count(*) FROM public.claim_execution_request($1, true) WHERE id = $1 AND state = 'running'", request.UUID).Scan(&count))
		require.Equal(t, 1, count)
		require.NoError(t, tx.QueryRow(ctx, "SELECT count(*) FROM public.claim_next_execution_request(true) WHERE id = $1 AND state = 'running'", duplicate.UUID).Scan(&count))
		require.Equal(t, 1, count)
		exec("ROLLBACK TO SAVEPOINT old_executor")
	}
	var expiry, gitLabExpiry *time.Time
	repo := requestrepo.New()
	bind := func(id uuid.UUID, want bool) {
		t.Helper()
		bound, err := repo.BindDelegatedProjectGitCleanup(ctx, tx, id, target, credentialSlug, credentialAt, expiry, gitLabExpiry)
		require.NoError(t, err)
		require.Equal(t, want, bound)
	}
	managedGitHub := args.Provider.GitHubInstallationID > 0
	managedGitLab := args.Provider.GitLabAccountID != ""
	managed := managedGitHub || managedGitLab
	reserveCredential := func(want bool) {
		t.Helper()
		rows, err := dbgen.New(tx).ReserveProjectGitCleanupCredential(ctx, dbgen.ReserveProjectGitCleanupCredentialParams{
			JobID: target.JobID, Attempt: target.Attempt, AttemptedAt: pgtype.Timestamptz{Time: target.AttemptedAt, Valid: true},
			CredentialUpdatedAt:      pgtype.Timestamptz{Time: credentialAt, Valid: true},
			GitlabConnectionRevision: pgtype.Int8{Int64: args.ConnectionRevision, Valid: managedGitLab},
		})
		require.NoError(t, err)
		require.Equal(t, want, rows == 1)
	}
	if managedGitHub {
		bind(request, false)
		expiry = new(time.Now().Add(-time.Minute))
		bind(request, false)
		expiry = new(time.Now().Add(time.Hour))
		bind(request, false)
	} else if managedGitLab {
		bind(request, false)
		require.NoError(t, tx.QueryRow(ctx, "SELECT access_token_expires_at FROM credential_oauth_grants WHERE credential_id=$1", args.CredentialID).Scan(&gitLabExpiry))
		bind(request, false)
	}
	if managed {
		reserveCredential(true)
		reserveCredential(false)
	}
	if managedGitLab {
		actual := gitLabExpiry
		gitLabExpiry = new(actual.Add(time.Second))
		bind(request, false)
		gitLabExpiry = actual
	}
	bind(request, true)
	bind(duplicate, false)
	advanceAttempt := func() {
		t.Helper()
		require.NoError(t, tx.QueryRow(ctx, `UPDATE river_job SET attempt=attempt+1, attempted_at=attempted_at+interval '1 second'
WHERE id=$1 RETURNING attempt, attempted_at`, target.JobID).Scan(&target.Attempt, &target.AttemptedAt))
	}
	exec("DELETE FROM execution_requests WHERE id=$1", request.UUID)
	advanceAttempt()
	if managedGitHub {
		expiry = new(time.Now().Add(30 * time.Minute))
	}
	if managed {
		reserveCredential(true)
	}
	if managedGitLab {
		previousAt := credentialAt
		exec("UPDATE credentials SET updated_at=updated_at+interval '1 second' WHERE id=$1", args.CredentialID)
		exec("UPDATE data_sources SET connection_test_revision=connection_test_revision+1 WHERE id=$1", args.SourceID)
		require.NoError(t, tx.QueryRow(ctx, "SELECT updated_at FROM credentials WHERE id=$1", args.CredentialID).Scan(&credentialAt))
		exec("UPDATE credential_oauth_grants SET access_token_expires_at=access_token_expires_at+interval '1 hour' WHERE credential_id=$1", args.CredentialID)
		require.NoError(t, tx.QueryRow(ctx, "SELECT access_token_expires_at FROM credential_oauth_grants WHERE credential_id=$1", args.CredentialID).Scan(&gitLabExpiry))
		bind(duplicate, false)
		rows, err := dbgen.New(tx).AdvanceProjectGitCleanupGitLabCredential(ctx, dbgen.AdvanceProjectGitCleanupGitLabCredentialParams{
			JobID: target.JobID, Attempt: target.Attempt, AttemptedAt: pgtype.Timestamptz{Time: target.AttemptedAt, Valid: true},
			PreviousAt: pgtype.Timestamptz{Time: previousAt, Valid: true}, RenewedAt: pgtype.Timestamptz{Time: credentialAt, Valid: true},
			PreviousConnectionRevision: args.ConnectionRevision,
		})
		require.NoError(t, err)
		require.EqualValues(t, 1, rows)
	}
	bind(duplicate, true)
	if managedGitHub {
		var boundExpiry time.Time
		require.NoError(t, tx.QueryRow(ctx, "SELECT github_token_expires_at FROM execution_project_git_cleanup_targets WHERE job_id=$1", target.JobID).Scan(&boundExpiry))
		require.WithinDuration(t, *expiry, boundExpiry, time.Microsecond)
	}
	request, duplicate = duplicate, uuid.New()
	exec(`INSERT INTO execution_requests (id, organization_id, kind, request_ciphertext, deadline_at, expires_at)
VALUES ($1, 81250, $2, 'synthetic', now() + interval '1 hour', now() + interval '2 hours')`, duplicate.UUID, kind)
	exec(`UPDATE execution_requests SET state='running', claim_token=$2, started_at=now(),
lease_expires_at=now()+interval '1 hour' WHERE id=$1`, request.UUID, lease.UUID)

	lookup := func(token uuid.UUID, target requestrepo.ProjectGitCleanupClaim) requestrepo.ProjectGitCleanupAuthorization {
		t.Helper()
		exec("SET LOCAL ROLE fixture_cleanup_executor")
		const operation = authorization.OperationCleanupDeletedProjectRemoteFiles
		facts, err := repo.ClaimedProjectGitCleanupAuthorization(ctx, tx, request, token, target,
			authorization.DelegationScopeKey(authorization.SourceDelegatedUser, operation),
			authorization.DelegationScopeKey(authorization.SourceDelegatedMachine, operation))
		require.NoError(t, err)
		exec("RESET ROLE")
		return facts
	}
	facts := lookup(lease, target)
	projectAllowed, err := authorization.CanWithResolvedFacts(ctx, model.Delete, model.ResourceProjects, facts.Project)
	require.NoError(t, err)
	require.True(t, projectAllowed)
	sourceAllowed, err := authorization.CanWithResolvedFacts(ctx, model.Read, model.ResourceDataSources, facts.Source)
	require.NoError(t, err)
	require.True(t, sourceAllowed)
	require.Empty(t, lookup(uuid.New(), target))
	if managedGitHub {
		exec("SAVEPOINT app_scope")
		for _, change := range []string{
			"UPDATE github_app_installations SET suspended_at=now() WHERE id=81251",
			"UPDATE github_app_installations SET account_id=923 WHERE id=81251",
			"UPDATE github_app_repositories SET removed_at=now() WHERE id=81251",
			"UPDATE execution_project_git_cleanup_targets SET github_token_expires_at=now()-interval '1 second' WHERE github_token_expires_at IS NOT NULL",
		} {
			exec(change)
			require.Empty(t, lookup(lease, target))
			exec("ROLLBACK TO SAVEPOINT app_scope")
		}
	}
	if managedGitLab {
		exec("SAVEPOINT gitlab_scope")
		for _, change := range []string{
			"UPDATE data_sources SET organization_gitlab_connection_id=NULL WHERE id=81251",
			"UPDATE credential_oauth_grants SET account=jsonb_build_object('ID','923') WHERE credential_id=81251",
			"UPDATE credential_oauth_grants SET scopes=ARRAY['api'] WHERE credential_id=81251",
			"UPDATE credential_oauth_grants SET access_token_expires_at=access_token_expires_at+interval '1 second' WHERE credential_id=81251",
			"UPDATE execution_project_git_cleanup_targets SET gitlab_token_expires_at=now()-interval '1 second' WHERE gitlab_token_expires_at IS NOT NULL",
		} {
			exec(change)
			require.Empty(t, lookup(lease, target))
			exec("ROLLBACK TO SAVEPOINT gitlab_scope")
		}
	}
	stale := target
	stale.AttemptedAt = stale.AttemptedAt.Add(time.Second)
	require.Empty(t, lookup(lease, stale))
	stale = target
	stale.Args = []byte("{}")
	require.Empty(t, lookup(lease, stale))

	exec("SAVEPOINT shared_backend")
	exec(`INSERT INTO projects (id, organization_id, name, slug, pipeline_backend_data_source_id,
    pipeline_backend_repo, pipeline_backend_tracked_branch, pipeline_backend_pipeline_dir)
VALUES (81254, 81250, 'Shared', 'shared', $1, $2, $3, $4)`, args.SourceID, args.Repository, args.Branch, args.PipelineDir)
	require.Empty(t, lookup(lease, target))
	exec("ROLLBACK TO SAVEPOINT shared_backend")

	if !managed {
		exec("SAVEPOINT aliased_backend")
		exec(`INSERT INTO data_sources (id, organization_id, credential_id, slug, name, type, config, is_active)
VALUES (81254, 81250, $1, 'cleanup-alias', 'Shared Git source', 'git', jsonb_build_object('repo_url', $2::text, 'base_path', 'connector-files'), true)`,
			args.CredentialID, args.Repository+"/")
		exec(`INSERT INTO projects (id, organization_id, name, slug, pipeline_backend_data_source_id,
    pipeline_backend_repo, pipeline_backend_tracked_branch, pipeline_backend_pipeline_dir)
VALUES (81254, 81250, 'Aliased', 'aliased', 81254, $1, $2, $3)`,
			args.Repository+"/", args.Branch, args.PipelineDir)
		require.Empty(t, lookup(lease, target))
		// Backend ownership follows the repository-root pipeline directory.
		exec("UPDATE projects SET pipeline_backend_pipeline_dir=$1 WHERE id=81254", "connector-files/"+args.PipelineDir)
		require.NotEmpty(t, lookup(lease, target))
		exec("UPDATE projects SET pipeline_backend_pipeline_dir=$1 WHERE id=81254", args.PipelineDir)

		remote, err := url.Parse(args.Repository)
		require.NoError(t, err)
		sshAlias := fmt.Sprintf("ssh://git@%s.:22%s/", remote.Hostname(), remote.Path)
		exec("UPDATE projects SET pipeline_backend_repo=$1 WHERE id=81254", sshAlias)
		require.Empty(t, lookup(lease, target))
		escapedAlias := remote.Scheme + "://" + remote.Host + "/%66ixture.git"
		exec("UPDATE projects SET pipeline_backend_repo=$1 WHERE id=81254", escapedAlias)
		require.Empty(t, lookup(lease, target))
		unrelated := remote.ResolveReference(&url.URL{Path: "/unrelated.git"}).String()
		exec("UPDATE projects SET pipeline_backend_repo=$1 WHERE id=81254", unrelated)
		require.NotEmpty(t, lookup(lease, target))
		exec("ROLLBACK TO SAVEPOINT aliased_backend")
	}

	exec("SAVEPOINT other_organization")
	exec(`INSERT INTO organizations (id, name, slug) VALUES (81255, 'Other tenant', 'other-cleanup-tenant');
INSERT INTO credentials (id, organization_id, slug, kind, credential_type, status, encrypted_payload)
VALUES (81255, 81255, 'cleanup-remote', 'static_secret', 'git', 'active', 'synthetic'::bytea);
INSERT INTO data_sources (id, organization_id, credential_id, slug, name, type, config, is_active)
VALUES (81255, 81255, 81255, 'shared-remote', 'Shared remote', 'git', '{}', true);`)
	exec(`INSERT INTO projects (id, organization_id, name, slug, pipeline_backend_data_source_id,
    pipeline_backend_repo, pipeline_backend_tracked_branch, pipeline_backend_pipeline_dir)
VALUES (81255, 81255, 'Other project', 'other-project', 81255, $1, $2, $3)`, args.Repository, args.Branch, args.PipelineDir)
	require.Empty(t, lookup(lease, target))
	for _, provider := range []struct{ https, ssh string }{
		{"https://github.com/fixture-cleanup/saved.git", "ssh://git@ssh.github.com:443/fixture-cleanup/saved.git"},
		{"https://gitlab.com/fixture-cleanup/saved.git", "ssh://git@altssh.gitlab.com:443/fixture-cleanup/saved.git"},
	} {
		aliased := args
		aliased.Repository = provider.https
		aliasTarget := target
		aliasTarget.Args, err = json.Marshal(aliased)
		require.NoError(t, err)
		exec("UPDATE river_job SET args=$2::jsonb WHERE id=$1", target.JobID, aliasTarget.Args)
		exec(`UPDATE queued_delegated_authorizations q SET request_digest=encode(sha256(convert_to(j.args::text,'UTF8')),'hex')
FROM river_job j WHERE q.job_id=j.id AND j.id=$1`, target.JobID)
		exec("UPDATE projects SET pipeline_backend_repo=$1 WHERE id=81255", "https://git.example.test/unrelated.git")
		require.NotEmpty(t, lookup(lease, aliasTarget))
		exec("UPDATE projects SET pipeline_backend_repo=$1 WHERE id=81255", provider.ssh)
		require.Empty(t, lookup(lease, aliasTarget))
	}
	exec("ROLLBACK TO SAVEPOINT other_organization")
	exec("SAVEPOINT changed_source_type")
	exec("UPDATE data_sources SET type='http' WHERE id=$1", args.SourceID)
	require.Empty(t, lookup(lease, target))
	exec("ROLLBACK TO SAVEPOINT changed_source_type")
	exec("SAVEPOINT rotated_credential")
	exec("UPDATE credentials SET updated_at=updated_at+interval '1 second' WHERE id=$1", args.CredentialID)
	require.Empty(t, lookup(lease, target))
	exec("ROLLBACK TO SAVEPOINT rotated_credential")
	exec("UPDATE mcp_oauth_grants SET revoked_at=now() WHERE member_id=81250")
	require.Empty(t, lookup(lease, target))
	exec("DELETE FROM execution_requests WHERE id=$1", request.UUID)
	advanceAttempt()
	if managed {
		reserveCredential(false)
	}
	bind(duplicate, false)
}

func checkProjectGitCleanupWorker(t *testing.T, ctx context.Context, pool *pgxpool.Pool, claim authorization.DeletedProjectCleanupClaim, args jobs.ProjectGitCleanupArgs, resolver datasourcessvc.Service, gitLab *projectCleanupGitLabFixture) {
	t.Helper()
	exec := func(statement string, args ...any) {
		t.Helper()
		_, err := pool.Exec(ctx, statement, args...)
		require.NoError(t, err)
	}
	var dispatched int
	remote := &availableProjectGitCleanupExecutor{execute: func(ctx context.Context, gotClaim authorization.DeletedProjectCleanupClaim, gotArgs model.ProjectGitCleanupArgs) error {
		require.Equal(t, claim, gotClaim)
		require.Equal(t, model.ProjectGitCleanupArgs(args), gotArgs)
		require.True(t, providercall.HasCheck(ctx))
		require.NoError(t, providercall.Check(ctx))
		if resolver != nil {
			auth, err := resolver.ResolveGitExecutionAuth(ctx, gotArgs.OrganizationSlug, gotArgs.DataSourceSlug)
			if err != nil {
				return err
			}
			require.NotNil(t, auth)
			require.NotEqual(t, args.Provider.CredentialVersion, auth.CredentialReference)
			require.JSONEq(t, `{"auth_type":"https","username":"oauth2","token":"renewed-cleanup-access"}`, string(auth.CredentialsJSON))
		}
		dispatched++
		return nil
	}}
	runner, err := projectssvc.NewProjectGitCleanupRunner(postgres.NewTransactionManager(pool), remote)
	require.NoError(t, err)
	cleanupWorker := &worker.ProjectGitCleanupWorker{Runner: runner}
	require.NoError(t, cleanupWorker.Register(river.NewWorkers()))
	job := &river.Job[jobs.ProjectGitCleanupArgs]{JobRow: &rivertype.JobRow{
		ID: claim.JobID, Kind: args.Kind(), Queue: args.InsertOpts().Queue,
		Attempt: int(claim.Attempt), AttemptedAt: &claim.AttemptedAt,
	}, Args: args}

	job.Queue = jobs.PipelineGitQueue
	require.ErrorIs(t, cleanupWorker.Work(ctx, job), authorization.ErrQueuedDelegationDenied)
	if args.Provider.GitLabAccountID != "" {
		job.Queue = jobs.DelegatedProjectGitCleanupQueue
		require.ErrorIs(t, cleanupWorker.Work(ctx, job), authorization.ErrQueuedDelegationDenied)
	}
	job.Queue = args.InsertOpts().Queue
	job.Attempt++
	require.ErrorIs(t, cleanupWorker.Work(ctx, job), authorization.ErrQueuedAuthorityLost)
	job.Attempt--
	exec("UPDATE river_job SET metadata=jsonb_build_object('cancel_attempted_at', now()) WHERE id=$1", claim.JobID)
	require.ErrorIs(t, cleanupWorker.Work(ctx, job), authorization.ErrQueuedAuthorityLost)
	exec("UPDATE river_job SET metadata=metadata-'cancel_attempted_at' WHERE id=$1", claim.JobID)
	exec("UPDATE data_sources SET connection_test_revision=connection_test_revision+1 WHERE id=$1", args.SourceID)
	require.ErrorIs(t, cleanupWorker.Work(ctx, job), authorization.ErrQueuedAuthorityLost)
	exec("UPDATE data_sources SET connection_test_revision=$1 WHERE id=$2", args.ConnectionRevision, args.SourceID)
	require.Zero(t, dispatched)
	if args.Provider.GitHubInstallationID > 0 {
		exec("UPDATE github_app_repositories SET removed_at=now() WHERE id=81251")
		require.ErrorIs(t, cleanupWorker.Work(ctx, job), authorization.ErrQueuedAuthorityLost)
		require.Zero(t, dispatched)
		exec("UPDATE github_app_repositories SET removed_at=NULL WHERE id=81251")
	}
	if args.Provider.GitLabAccountID != "" {
		exec("UPDATE credential_oauth_grants SET scopes=ARRAY['api'] WHERE credential_id=81251")
		require.ErrorIs(t, cleanupWorker.Work(ctx, job), authorization.ErrQueuedAuthorityLost)
		require.Zero(t, dispatched)
		exec("UPDATE credential_oauth_grants SET scopes=ARRAY['read_user','api','write_repository'] WHERE credential_id=81251")
	}
	if gitLab != nil {
		exec("UPDATE credential_oauth_grants SET access_token_expires_at=now()-interval '1 minute' WHERE credential_id=81251")
		advanceClaim := func() {
			claim.Attempt++
			require.NoError(t, pool.QueryRow(ctx, `UPDATE river_job SET attempt=$1, attempted_at=attempted_at+interval '1 second'
WHERE id=$2 RETURNING attempted_at`, claim.Attempt, claim.JobID).Scan(&claim.AttemptedAt))
		}
		gitLab.afterRefresh = func() {
			advanceClaim()
			newRow := *job.JobRow
			newRow.Attempt, newRow.AttemptedAt = int(claim.Attempt), &claim.AttemptedAt
			err := cleanupWorker.Work(ctx, &river.Job[jobs.ProjectGitCleanupArgs]{JobRow: &newRow, Args: args})
			require.Error(t, err, "a newer attempt must wait while the rotation is in progress")
			var canceled *river.JobCancelError
			require.NotErrorAs(t, err, &canceled)
			advanceClaim()
		}
		require.ErrorIs(t, cleanupWorker.Work(ctx, job), authorization.ErrQueuedAuthorityLost)
		require.Zero(t, dispatched)
		require.Equal(t, 1, gitLab.refreshCount)
		require.Zero(t, gitLab.lookupCount, "the expired claim cannot use the rotated credential")
		var connectionRevision int64
		require.NoError(t, pool.QueryRow(ctx, "SELECT gitlab_connection_revision FROM execution_project_git_cleanup_targets WHERE job_id=$1", claim.JobID).Scan(&connectionRevision))
		require.Equal(t, args.ConnectionRevision+1, connectionRevision)
		job.Attempt, job.AttemptedAt = int(claim.Attempt), &claim.AttemptedAt

		err := cleanupWorker.Work(ctx, job)
		require.Error(t, err)
		var canceled *river.JobCancelError
		require.NotErrorAs(t, err, &canceled)
		require.Zero(t, dispatched)
		require.Equal(t, 1, gitLab.refreshCount)
		require.Equal(t, 1, gitLab.lookupCount)
		advanceClaim()
		job.Attempt, job.AttemptedAt = int(claim.Attempt), &claim.AttemptedAt
	}
	require.NoError(t, cleanupWorker.Work(ctx, job))
	require.Equal(t, 1, dispatched)
	if gitLab != nil {
		require.Equal(t, 1, gitLab.refreshCount)
		require.Equal(t, 2, gitLab.lookupCount)
	}

	if args.Provider.GitHubInstallationID > 0 || args.Provider.GitLabAccountID != "" {
		require.ErrorIs(t, cleanupWorker.Work(ctx, job), authorization.ErrQueuedAuthorityLost)
		exec(`UPDATE execution_project_git_cleanup_targets
SET credential_preparation_reserved=false, provider_access_started_at=now() WHERE job_id=$1`, job.ID)
		nextTime := claim.AttemptedAt.Add(time.Second)
		job.Attempt++
		job.AttemptedAt = &nextTime
		exec("UPDATE river_job SET attempt=$1, attempted_at=$2 WHERE id=$3", job.Attempt, nextTime, job.ID)
		require.ErrorIs(t, cleanupWorker.Work(ctx, job), authorization.ErrQueuedAuthorityLost)
		require.Equal(t, 1, dispatched, "the fenced job must not prepare a second provider credential")
		return
	}

	remote.execute = func(ctx context.Context, _ authorization.DeletedProjectCleanupClaim, _ model.ProjectGitCleanupArgs) error {
		require.NoError(t, providercall.Check(ctx))
		return writegate.ErrAcknowledgementUncertain.WithPublicDetail("fixture provider detail")
	}
	err = cleanupWorker.Work(ctx, job)
	var canceled *river.JobCancelError
	require.ErrorAs(t, err, &canceled)
	require.ErrorIs(t, err, writegate.ErrAcknowledgementUncertain)
	require.NotContains(t, err.Error(), "fixture provider detail")

	remote.execute = func(ctx context.Context, _ authorization.DeletedProjectCleanupClaim, _ model.ProjectGitCleanupArgs) error {
		require.NoError(t, providercall.Check(ctx))
		exec("UPDATE mcp_oauth_grants SET revoked_at=now() WHERE member_id=81250 AND revoked_at IS NULL")
		if err := providercall.CheckDispatch(ctx); err != nil {
			return err
		}
		dispatched++
		return nil
	}
	require.ErrorIs(t, cleanupWorker.Work(ctx, job), authorization.ErrQueuedAuthorityLost)
	require.Equal(t, 1, dispatched, "revocation before provider dispatch must prevent another effect")
}

type projectCleanupGitLabFixture struct {
	gitLabSetupWriterFixture
	refreshCount, lookupCount int
	afterRefresh              func()
}

func (f *projectCleanupGitLabFixture) ExchangeCode(context.Context, credentialssvc.ExchangeCodeParams) (credentialssvc.OAuthTokenSet, error) {
	return credentialssvc.OAuthTokenSet{
		GitLabBaseURL: "https://gitlab.example.test", AccessToken: "original-cleanup-access", RefreshToken: "original-cleanup-refresh",
		ExpiresAt: time.Now().Add(time.Hour), Scopes: []string{"read_user", "api", "write_repository"}, Account: credentialssvc.ProviderAccount{ID: "922"},
	}, nil
}

func (f *projectCleanupGitLabFixture) Refresh(ctx context.Context, args credentialssvc.RefreshParams) (credentialssvc.OAuthTokenSet, error) {
	if err := providercall.Check(ctx); err != nil {
		return credentialssvc.OAuthTokenSet{}, err
	}
	if args.RefreshToken != "original-cleanup-refresh" {
		return credentialssvc.OAuthTokenSet{}, fmt.Errorf("unexpected fixture refresh credential")
	}
	f.refreshCount++
	if f.afterRefresh != nil {
		f.afterRefresh()
	}
	return credentialssvc.OAuthTokenSet{
		AccessToken: "renewed-cleanup-access", RefreshToken: "renewed-cleanup-refresh",
		ExpiresAt: time.Now().Add(time.Hour), Scopes: []string{"read_user", "api", "write_repository"}, Account: credentialssvc.ProviderAccount{ID: "922"},
	}, nil
}

func (f *projectCleanupGitLabFixture) ResolveRepository(ctx context.Context, token, repositoryID string) (credentialssvc.ProviderRepository, error) {
	if err := providercall.Check(ctx); err != nil {
		return credentialssvc.ProviderRepository{}, err
	}
	if token != "renewed-cleanup-access" || repositoryID != "942" {
		return credentialssvc.ProviderRepository{}, fmt.Errorf("unexpected fixture repository credential")
	}
	f.lookupCount++
	if f.lookupCount == 1 {
		return credentialssvc.ProviderRepository{}, fmt.Errorf("transient GitLab fixture lookup failure")
	}
	const webURL = "https://gitlab.example.test/fixture-cleanup/pipelines"
	return credentialssvc.ProviderRepository{ID: "942", Name: "pipelines", FullName: "fixture-cleanup/pipelines", WebURL: webURL, CloneURL: webURL + ".git"}, nil
}
