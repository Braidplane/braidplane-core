package pipelinegit

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

type resolutionSnapshot struct {
	request  RemoteSourceRequest
	snapshot RemoteSourceSnapshot
	err      error
}

func (*resolutionSnapshot) SupportsDelegatedProjectSource() bool { return true }

func (s *resolutionSnapshot) ExecuteGitSourceSnapshot(_ context.Context, q RemoteSourceRequest) (*RemoteSourceSnapshot, error) {
	s.request = q
	return &s.snapshot, s.err
}

type resolutionGrant struct {
	dispatchAuth
	checkErr error
}

func (g *resolutionGrant) PrepareDelegatedProjectSource(ctx context.Context, _ slug.Slug, target datasourcessvc.DelegatedGitProjectSource) (context.Context, datasourcessvc.GitExecutionAuth, *datasourcessvc.DelegatedGitProjectSource, error) {
	return providercall.WithCheck(ctx, func(context.Context) error { return g.checkErr }), g.auth, &target, nil
}

func TestSourceResolutionRejectsPartialSnapshots(t *testing.T) {
	ctx := t.Context()
	backend := &model.ProjectPipelineBackend{DataSourceSlug: "source", TrackedBranch: " stable ", Repo: "example.test/team/daily", PipelineDir: "flows"}
	var lookupErr error
	projects := fakeProjectBackend{getFn: func(_ context.Context, org, project slug.Slug) (*model.Project, error) {
		require.Equal(t, slug.Slug("acme"), org)
		require.Equal(t, slug.Slug("sales"), project)
		return &model.Project{PipelineBackend: backend}, lookupErr
	}}
	q := SourceRequest{ProjectSlug: "sales", Operation: datasourcessvc.ReconcilePipelinesOperation}
	grant := &resolutionGrant{}
	remote := &resolutionSnapshot{snapshot: RemoteSourceSnapshot{SourceRepo: &backend.Repo, LastAppliedCommit: new("saved"), SourceRef: new("refs/heads/stable")}}
	_, err := NewRemoteSourceResolver(projects, grant, remote, 0)
	require.ErrorContains(t, err, "dependencies")
	resolver, err := NewRemoteSourceResolver(projects, grant, remote, 512)
	require.NoError(t, err)
	reject := func(ctx context.Context, want error) {
		t.Helper()
		s, err := resolver.Resolve(ctx, "acme", q)
		require.ErrorIs(t, err, want)
		require.Nil(t, s)
	}
	lookupErr = context.Canceled
	reject(ctx, context.Canceled)
	lookupErr = nil
	backend.TrackedBranch = " "
	reject(ctx, ErrSourceRequired)
	backend.TrackedBranch = " stable "
	require.Empty(t, grant.lookups)
	grant.err = context.DeadlineExceeded
	reject(ctx, context.DeadlineExceeded)
	require.Zero(t, remote.request)
	grant.err = nil
	remote.err = context.Canceled
	reject(ctx, context.Canceled)
	require.Equal(t, RemoteSourceRequest{OrganizationSlug: "acme", DataSourceSlug: "source", Branch: "stable", MaxBytes: 512, MaxFiles: MaxRemoteSourceSnapshotFiles}, remote.request)
	remote.err = nil
	s, err := resolver.Resolve(ctx, "acme", q)
	require.NoError(t, err)
	s.Cleanup()
	require.Equal(t, new("saved"), s.LastAppliedCommit)
	require.Equal(t, new("refs/heads/stable"), s.SourceRef)
	require.Equal(t, slug.Slug("source"), s.DataSourceSlug)

	delegated := delegatedRepositoryBootstrapContext(t)
	unguarded, err := NewRemoteSourceResolver(projects, &grant.dispatchAuth, remote, 512)
	require.NoError(t, err)
	denied, err := unguarded.Resolve(delegated, "acme", q)
	require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
	require.Nil(t, denied)
	remote.request = RemoteSourceRequest{}
	q.PipelineDir = "other"
	reject(delegated, authorization.ErrQueuedAuthorityLost)
	require.Zero(t, remote.request)
	q.PipelineDir = "flows"
	grant.auth.CredentialsJSON = []byte("test")
	remote.snapshot.SourceRepo = new("example.test/team/other")
	reject(delegated, authorization.ErrQueuedAuthorityLost)
	require.Equal(t, make([]byte, 4), grant.auth.CredentialsJSON)
	require.Equal(t, "flows", remote.request.Delegated.PipelineDir)
	remote.snapshot.SourceRepo = &backend.Repo
	grant.checkErr = context.Canceled
	reject(delegated, context.Canceled)
}

func TestSourceResolutionReleasesAuthBeforeReturningFailure(t *testing.T) {
	projects := fakeProjectBackend{getFn: func(context.Context, slug.Slug, slug.Slug) (*model.Project, error) {
		return &model.Project{PipelineBackend: &model.ProjectPipelineBackend{TrackedBranch: "stable"}}, nil
	}}
	cleanups := 0
	var lookupErr error
	auth := fakeGitAuthResolver{resolveFn: func(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.GitDataSourceAuth, error) {
		return &datasourcessvc.GitDataSourceAuth{Cleanup: func() { cleanups++ }}, lookupErr
	}}
	_, err := NewSourceResolver(nil, auth)
	require.ErrorContains(t, err, "backend service")
	_, err = NewSourceResolver(projects, nil)
	require.ErrorContains(t, err, "auth resolver")
	local, err := NewSourceResolver(projects, auth)
	require.NoError(t, err)
	_, err = local.Resolve(delegatedRepositoryBootstrapContext(t), "acme", SourceRequest{})
	require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
	lookupErr = context.Canceled
	_, err = local.Resolve(t.Context(), "acme", SourceRequest{})
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, cleanups)
	lookupErr = nil
	remote := &recordingRemoteGit{cloneErrByBranch: map[string]error{"stable": context.DeadlineExceeded}}
	r := &resolver{projectBackend: projects, gitAuthResolver: auth, remoteGit: proposalPreflightFailure{remote}}
	s, err := r.Resolve(t.Context(), "acme", SourceRequest{})
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, s)
	require.Empty(t, remote.clonedBranch)
	require.Equal(t, 1, cleanups)
	r.remoteGit = remote
	s, err = r.Resolve(t.Context(), "acme", SourceRequest{})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Nil(t, s)
	require.Equal(t, "stable", remote.clonedBranch)
	require.Equal(t, 2, cleanups)
}
