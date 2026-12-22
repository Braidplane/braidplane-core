package executionbroker

import (
	"context"
	"encoding/json"
	"io"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	requestrepo "github.com/Braidplane/braidplane-core/postgres/executionrequests"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

type repositoryBindingDB struct {
	postgres.DBTX
	writes  int
	failure error
	allowed bool
	facts   []byte
}

func (d *repositoryBindingDB) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	d.writes++
	return pgconn.NewCommandTag("UPDATE 0"), d.failure
}
func (d *repositoryBindingDB) QueryRow(context.Context, string, ...any) pgx.Row { return d }
func (d *repositoryBindingDB) Scan(dest ...any) error {
	if d.failure != nil {
		return d.failure
	}
	switch v := dest[0].(type) {
	case *bool:
		*v = d.allowed
	case *[]byte:
		*v = d.facts
	default:
		return xerror.Unexpected().Detail("unexpected repository authorization result")
	}
	return nil
}

func repositoryWriteAuth(kind model.DataSourceType) datasourcessvc.GitExecutionAuth {
	config := []byte(`{"repository":"team/ledger"}`)
	return datasourcessvc.GitExecutionAuth{GitDataSourceSlug: "origin", GitWritable: true, DataSourceType: kind, GitCredentialSlug: "deploy", GitCredentialRevision: "2025-01-01T00:00:00Z", CredentialReference: "deploy/2025-01-01T00:00:00Z", ConfigJSON: config, GitConfigurationHash: model.GitConfigurationHash(config)}
}

func ledgerSourceLookup() pipelinegit.RemoteSourceRequest {
	source := &datasourcessvc.DelegatedGitProjectSource{Source: "origin", Project: "sales", Branch: "main", PipelineDir: "flows", Repository: "team/ledger"}
	source.Git.Source = source.Source
	source.Git.Operation = datasourcessvc.AdoptPipelineBackendOperation
	source.ProjectGrant.TargetID = "project"
	source.Git.Authorization.TargetID = "source"
	return pipelinegit.RemoteSourceRequest{DataSourceSlug: source.Source, Branch: source.Branch, Delegated: source, Auth: repositoryWriteAuth(model.DataSourceTypeGit)}
}

func ledgerCleanupRequest() pipelinegit.RemoteProjectGitCleanupRequest {
	auth := repositoryWriteAuth(model.DataSourceTypeGitlab)
	return pipelinegit.RemoteProjectGitCleanupRequest{Auth: auth, Args: model.ProjectGitCleanupArgs{OrganizationSlug: "tenant", DataSourceSlug: "origin", Delegated: true, Provider: model.GitProviderBinding{Provider: auth.DataSourceType.String(), ConfigDigest: auth.GitConfigurationHash, CredentialVersion: auth.CredentialReference}}}
}

func TestProjectRepositoryBindingRejectsChangedTargetsBeforeStorage(t *testing.T) {
	ctx, id := t.Context(), uuid.New()
	db := &repositoryBindingDB{}
	b := &Broker{}
	denied, lost := authorization.ErrQueuedDelegationDenied, authorization.ErrQueuedAuthorityLost
	lookup := ledgerSourceLookup()
	lookup.Branch = "other"
	require.ErrorIs(t, bindDelegatedProjectGitSource(ctx, db, id, lookup), denied)
	lookup = ledgerSourceLookup()
	lookup.Delegated.PipelineDir = ""
	require.ErrorIs(t, bindDelegatedProjectGitSource(ctx, db, id, lookup), denied)
	require.ErrorIs(t, b.checkDelegatedProjectGitSource(ctx, id, uuid.New(), lookup.Delegated), denied)
	lookup = ledgerSourceLookup()
	lookup.Delegated.ProjectGrant.PrincipalID = "another-member"
	require.ErrorIs(t, bindDelegatedProjectGitSource(ctx, db, id, lookup), lost)
	lookup = ledgerSourceLookup()
	lookup.Auth.CredentialReference = "deploy/invalid"
	require.ErrorIs(t, bindDelegatedProjectGitSource(ctx, db, id, lookup), lost)
	require.ErrorIs(t, bindDelegatedGitBranch(ctx, db, id, datasourcessvc.GitBranchRequest{Auth: lookup.Auth, Delegated: &lookup.Delegated.Git}), lost)
	require.ErrorIs(t, b.checkDelegatedGitBranch(ctx, id, uuid.New(), "unrecognized"), denied)
	cleanup := ledgerCleanupRequest()
	cleanup.Auth.ConfigJSON = []byte(`{}`)
	require.ErrorIs(t, b.bindDelegatedProjectGitCleanup(ctx, db, id, cleanup), lost)
	cleanup = ledgerCleanupRequest()
	cleanup.Args.Provider.CredentialVersion = "deploy/2024-01-01T00:00:00Z"
	require.ErrorIs(t, b.bindDelegatedProjectGitCleanup(ctx, db, id, cleanup), lost)
	cleanup = ledgerCleanupRequest()
	cleanup.Args.Provider.GitLabAccountID = "account"
	require.ErrorIs(t, b.bindDelegatedProjectGitCleanup(ctx, db, id, cleanup), lost)
	auth := repositoryWriteAuth(model.DataSourceTypeGithub)
	review := &pipelinegit.ReviewedBackendExecution{Org: "tenant", Source: "origin", Credential: "deploy", CredentialUpdatedAt: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)}
	require.ErrorIs(t, bindReviewedBackendExecution(ctx, db, id, "other", "origin", auth, review), pipelinegit.ErrReviewedBackendExecutionStale)
	review.CredentialUpdatedAt = review.CredentialUpdatedAt.Add(time.Second)
	require.ErrorIs(t, bindReviewedBackendExecution(ctx, db, id, "tenant", "origin", auth, review), pipelinegit.ErrReviewedBackendExecutionStale)
	require.Zero(t, db.writes)
}

func TestRepositoryBindingDistinguishesMissingOwnerFromStorageFailure(t *testing.T) {
	ctx, id := t.Context(), uuid.New()
	lookup := ledgerSourceLookup()
	cleanup := ledgerCleanupRequest()
	cleanup.Args.Provider.GitLabAccountID = "account"
	cleanup.Auth.ProviderAPI = &datasourcessvc.GitProviderAPIAccess{ExpiresAt: time.Now().Add(time.Hour)}
	auth := repositoryWriteAuth(model.DataSourceTypeGithub)
	review := &pipelinegit.ReviewedBackendExecution{Org: "tenant", Source: "origin", Credential: "deploy", CredentialUpdatedAt: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)}
	b := &Broker{}
	for _, tc := range []struct {
		name  string
		bind  func(postgres.DBTX) error
		stale error
	}{
		{"project source", func(db postgres.DBTX) error { return bindDelegatedProjectGitSource(ctx, db, id, lookup) }, authorization.ErrQueuedAuthorityLost},
		{"branch", func(db postgres.DBTX) error {
			return bindDelegatedGitBranch(ctx, db, id, datasourcessvc.GitBranchRequest{Auth: lookup.Auth, Delegated: &datasourcessvc.DelegatedGitBranchBinding{Source: "origin"}})
		}, authorization.ErrQueuedAuthorityLost},
		{"managed cleanup", func(db postgres.DBTX) error { return b.bindDelegatedProjectGitCleanup(ctx, db, id, cleanup) }, authorization.ErrQueuedAuthorityLost},
		{"reviewed backend", func(db postgres.DBTX) error {
			return bindReviewedBackendExecution(ctx, db, id, "tenant", "origin", auth, review)
		}, pipelinegit.ErrReviewedBackendExecutionStale},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &repositoryBindingDB{}
			require.ErrorIs(t, tc.bind(db), tc.stale)
			db.failure = io.ErrUnexpectedEOF
			require.ErrorIs(t, tc.bind(db), db.failure)
			require.Equal(t, 2, db.writes)
		})
	}
}

func TestRepositoryDispatchRechecksOwnership(t *testing.T) {
	ctx, id, lease := t.Context(), uuid.New(), uuid.New()
	db := &repositoryBindingDB{failure: io.ErrUnexpectedEOF}
	b := &Broker{txm: testutil.FakeTransactionManager{Tx: db}}
	lookup := ledgerSourceLookup().Delegated
	cleanup := requestrepo.ProjectGitCleanupClaim{JobID: 1, Attempt: 1}
	guard := b.guardReviewedBackendExecution(ctx, id, lease, true)
	require.ErrorIs(t, providercall.Check(guard), db.failure)
	require.ErrorIs(t, providercall.Check(b.guardReviewedBackendExecution(ctx, id, lease, false)), db.failure)
	require.ErrorIs(t, b.checkDelegatedProjectGitSource(ctx, id, lease, lookup), db.failure)
	require.ErrorIs(t, b.checkDelegatedProjectGitCleanup(ctx, id, lease, cleanup), db.failure)
	require.ErrorIs(t, b.checkDelegatedGitBranch(ctx, id, lease, datasourcessvc.ListDataSourceBranchesOperation), db.failure)
	db.failure = nil
	db.allowed = true
	require.NoError(t, providercall.Check(guard))
	db.allowed = false
	require.ErrorIs(t, providercall.Check(guard), pipelinegit.ErrReviewedBackendExecutionStale)
	require.ErrorIs(t, b.checkDelegatedProjectGitCleanup(ctx, id, lease, cleanup), authorization.ErrQueuedAuthorityLost)
	at := time.Now()
	lookup.ExpectedProjectUpdatedAt = &at
	require.ErrorIs(t, b.checkDelegatedProjectGitSource(ctx, id, lease, lookup), authorization.ErrQueuedAuthorityLost)
	facts := func(target string, permissions ...string) model.AuthorizationFacts {
		return model.AuthorizationFacts{PrincipalID: "member", OrganizationID: "tenant", Valid: true, TargetID: target, Bindings: []model.AuthorizationBinding{{Scope: "organization", ScopeID: "tenant", Permissions: permissions}}}
	}
	setFacts := func(value any) {
		t.Helper()
		data, err := json.Marshal(value)
		require.NoError(t, err)
		db.facts = data
	}
	replacement := requestrepo.ProjectGitSourceAuthorization{Replacement: true, Project: facts("projects:sales", "projects:update"), Source: facts("datasources:origin", "datasources:read")}
	setFacts(replacement)
	require.ErrorIs(t, b.checkDelegatedProjectGitSource(ctx, id, lease, lookup), authorization.ErrQueuedAuthorityLost)
	replacement.Project = facts("projects:sales", "projects:update", "pipelines:update")
	setFacts(replacement)
	require.NoError(t, b.checkDelegatedProjectGitSource(ctx, id, lease, lookup))
	setFacts(facts("datasources:origin", "datasources:update"))
	require.ErrorIs(t, b.checkDelegatedGitBranch(ctx, id, lease, datasourcessvc.SelectProviderRepositoryOperation), authorization.ErrQueuedAuthorityLost)
	setFacts(facts("datasources:origin", "datasources:update", "datasources:read"))
	require.NoError(t, b.checkDelegatedGitBranch(ctx, id, lease, datasourcessvc.SelectProviderRepositoryOperation))
}

type cleanupCredentialLookup func(context.Context) (*datasourcessvc.GitExecutionAuth, error)

func (f cleanupCredentialLookup) ResolveGitExecutionAuth(ctx context.Context, _, _ slug.Slug) (*datasourcessvc.GitExecutionAuth, error) {
	return f(ctx)
}

func TestDeletedProjectCleanupStopsWhenCredentialAuthorityChanges(t *testing.T) {
	b := &Broker{dispatcher: NewPollerDispatcher()}
	args := ledgerCleanupRequest().Args
	claim := authorization.DeletedProjectCleanupClaim{JobID: 1, Attempt: 1}
	lost := authorization.ErrQueuedAuthorityLost
	failure := io.ErrUnexpectedEOF
	var auth *datasourcessvc.GitExecutionAuth
	var resolveErr, guardErr error
	revokeOnLookup := false
	calls := 0
	executor := b.ProjectGitCleanupExecutor(cleanupCredentialLookup(func(context.Context) (*datasourcessvc.GitExecutionAuth, error) {
		calls++
		if revokeOnLookup {
			guardErr = lost
		}
		return auth, resolveErr
	}), false, true)
	require.False(t, b.ProjectGitCleanupExecutor(nil, false, false).SupportsDelegatedProjectGitCleanupSource(model.DataSourceTypeGit, false))
	require.False(t, executor.SupportsDelegatedProjectGitCleanupSource(model.DataSourceTypePostgres, false))
	require.True(t, executor.SupportsDelegatedProjectGitCleanupSource(model.DataSourceTypeGitlab, true))
	require.ErrorIs(t, executor.ExecuteDelegatedProjectGitCleanup(t.Context(), claim, args), authorization.ErrQueuedDelegationDenied)
	guardErr = lost
	ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return guardErr })
	require.ErrorIs(t, executor.ExecuteDelegatedProjectGitCleanup(ctx, claim, args), lost)
	require.Zero(t, calls)
	guardErr = nil
	resolveErr = failure
	require.ErrorIs(t, executor.ExecuteDelegatedProjectGitCleanup(ctx, claim, args), failure)
	resolveErr = nil
	require.ErrorIs(t, executor.ExecuteDelegatedProjectGitCleanup(ctx, claim, args), lost)
	auth = &datasourcessvc.GitExecutionAuth{DataSourceType: model.DataSourceTypeGithub, CredentialsJSON: []byte("fixture")}
	require.ErrorIs(t, executor.ExecuteDelegatedProjectGitCleanup(ctx, claim, args), lost)
	require.Equal(t, make([]byte, 7), auth.CredentialsJSON)
	auth.DataSourceType = model.DataSourceTypeGitlab
	auth.CredentialsJSON = []byte("fixture")
	revokeOnLookup = true
	require.ErrorIs(t, executor.ExecuteDelegatedProjectGitCleanup(ctx, claim, args), lost)
	require.Equal(t, 4, calls)
	require.Equal(t, make([]byte, 7), auth.CredentialsJSON)
}

func TestReviewedRepositoryDeletionSelectsCleanup(t *testing.T) {
	require.Equal(t, kindReviewedBackendCleanup, reviewedBackendRepositoryKind(pipelinegit.RepositoryActionDelete))
	require.Empty(t, reviewedBackendRepositoryKind("unsupported"))
}
