package pipelinegit

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

func TestRepositorySetupReleasesRejectedConnections(t *testing.T) {
	ctx := t.Context()
	_, err := NewRepositoryManager(nil)
	require.ErrorContains(t, err, "resolver")
	var auth datasourcessvc.GitDataSourceAuth
	var lookupErr error
	cleanups := 0
	manager, err := NewRepositoryManager(fakeGitAuthResolver{resolveFn: func(_ context.Context, org, source slug.Slug) (*datasourcessvc.GitDataSourceAuth, error) {
		require.Equal(t, slug.Slug("org"), org)
		require.Equal(t, slug.Slug("source"), source)
		auth.Cleanup = func() { cleanups++ }
		return &auth, lookupErr
	}})
	require.NoError(t, err)
	op := RepositoryBootstrapOperation{OrganizationSlug: "org", DataSourceSlug: "source", Owner: " team ", Name: " daily ", DefaultBranch: "stable"}
	lookupErr = context.Canceled
	require.ErrorIs(t, manager.ValidateRepository(ctx, "org", "source", "stable"), context.Canceled)
	require.Zero(t, cleanups)
	lookupErr = nil
	auth.Provider = "gitlab"
	result, err := manager.BootstrapRepository(ctx, op)
	require.Nil(t, result)
	require.ErrorIs(t, err, ErrRepositoryBootstrapUnsupported)
	require.Equal(t, 1, cleanups)
	auth.Provider = "github"
	require.ErrorContains(t, manager.DeleteRepository(ctx, op), "token is required")
	require.Equal(t, 2, cleanups)
	auth.Env = []string{"GITHUB_TOKEN=fixture"}
	auth.RepoURL = "https://github.com/team"
	result, err = manager.BootstrapRepository(ctx, op)
	require.Nil(t, result)
	require.ErrorContains(t, err, "owner and repo")
	require.Equal(t, 3, cleanups)
	auth.RepoURL = "https://github.com/team/existing.git"
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	result, err = manager.BootstrapRepository(canceled, op)
	require.ErrorContains(t, err, "github base_url blocked")
	require.Nil(t, result)
	require.Equal(t, 4, cleanups)
}

func TestRepositorySetupResolvedActionsRequireReviewAndProvider(t *testing.T) {
	ctx := t.Context()
	q := RemoteRepositoryRequest{Reviewed: &ReviewedBackendExecution{}}
	result, err := ExecuteResolvedGitRepository(ctx, q)
	require.ErrorIs(t, err, ErrReviewedBackendExecutionStale)
	require.Nil(t, result)
	denied := providercall.WithCheck(ctx, func(context.Context) error { return context.Canceled })
	_, err = ExecuteResolvedGitRepository(denied, q)
	require.ErrorIs(t, err, context.Canceled)
	checked := providercall.WithCheck(ctx, func(context.Context) error { return nil })
	_, err = ExecuteResolvedGitRepository(checked, q)
	require.ErrorContains(t, err, "invalid Git credentials")
	q.Auth = snapshotDirectoryAuth(t, t.TempDir())
	_, err = ExecuteResolvedGitRepository(checked, q)
	require.ErrorContains(t, err, "action is invalid")
	for _, action := range []string{RepositoryActionValidate, RepositoryActionBootstrap, RepositoryActionDelete} {
		q.Action = action
		result, err = ExecuteResolvedGitRepository(checked, q)
		require.Nil(t, result)
		require.ErrorIs(t, err, ErrRepositoryBootstrapUnsupported)
	}
	_, err = ExecuteResolvedGitProposalRefresh(ctx, RemoteProposalRefreshRequest{})
	require.ErrorContains(t, err, "invalid Git credentials")
	_, err = ExecuteResolvedGitProposalRefresh(ctx, RemoteProposalRefreshRequest{Auth: q.Auth})
	require.ErrorContains(t, err, "proposal ID is required")
}
