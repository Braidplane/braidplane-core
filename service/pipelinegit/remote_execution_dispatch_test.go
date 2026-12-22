package pipelinegit

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

type dispatchAuth struct {
	auth    datasourcessvc.GitExecutionAuth
	err     error
	lookups [][2]slug.Slug
}

func (a *dispatchAuth) ResolveGitExecutionAuth(_ context.Context, org, source slug.Slug) (*datasourcessvc.GitExecutionAuth, error) {
	a.lookups = append(a.lookups, [2]slug.Slug{org, source})
	return &a.auth, a.err
}

type dispatchRecorder struct {
	RemoteExecutor
	writes       []RemoteWriteRequest
	deletes      []RemoteDeleteRequest
	repositories []RemoteRepositoryRequest
}

func (r *dispatchRecorder) ExecuteGitWrite(_ context.Context, q RemoteWriteRequest) error {
	r.writes = append(r.writes, q)
	return context.Canceled
}

func (r *dispatchRecorder) ExecuteGitDelete(_ context.Context, q RemoteDeleteRequest) error {
	r.deletes = append(r.deletes, q)
	return context.Canceled
}

func (r *dispatchRecorder) ExecuteGitRepository(_ context.Context, q RemoteRepositoryRequest) (*RepositoryBootstrapResult, error) {
	r.repositories = append(r.repositories, q)
	if q.Action == RepositoryActionBootstrap {
		return &RepositoryBootstrapResult{RepositoryID: "42", FirstCommitSHA: "seed"}, nil
	}
	return nil, context.Canceled
}

func TestRemoteDispatchRequiresDependencies(t *testing.T) {
	_, err := NewRemoteFileExecutor(nil, &dispatchRecorder{})
	require.ErrorContains(t, err, "dependencies")
	_, err = NewRemoteProposalExecutor(&dispatchAuth{}, nil)
	require.ErrorContains(t, err, "dependencies")
	_, err = NewRemoteRepositoryManager(nil, &dispatchRecorder{})
	require.ErrorContains(t, err, "dependencies")
}

func TestRemoteDispatchStopsOnLookupFailure(t *testing.T) {
	ctx := t.Context()
	a := &dispatchAuth{err: context.DeadlineExceeded}
	r := &dispatchRecorder{}
	files, err := NewRemoteFileExecutor(a, r)
	require.NoError(t, err)
	repo, err := NewRemoteRepositoryManager(a, r)
	require.NoError(t, err)
	write := WriteFileOperation{OrganizationSlug: "org", DataSourceSlug: "source", Path: "daily.yaml", Content: []byte("daily")}
	del := DeleteFileOperation{OrganizationSlug: "org", DataSourceSlug: "source", Path: "old.yaml", Branch: new("stable")}
	require.ErrorIs(t, files.WriteFile(ctx, write), context.DeadlineExceeded)
	require.ErrorIs(t, files.DeleteFile(ctx, del), context.DeadlineExceeded)
	require.ErrorIs(t, repo.ValidateRepository(ctx, "org", "source", "stable"), context.DeadlineExceeded)
	require.Empty(t, r.writes)
	require.Empty(t, r.deletes)
	require.Empty(t, r.repositories)

	a.err = nil
	a.auth.CredentialReference = "writer/2"
	require.ErrorIs(t, files.WriteFile(ctx, write), context.Canceled)
	require.ErrorIs(t, files.DeleteFile(ctx, del), context.Canceled)
	require.Equal(t, []RemoteWriteRequest{{Auth: a.auth, Operation: write}}, r.writes)
	require.Equal(t, []RemoteDeleteRequest{{Auth: a.auth, Operation: del}}, r.deletes)
	require.Len(t, a.lookups, 5)
	for _, pair := range a.lookups {
		require.Equal(t, [2]slug.Slug{"org", "source"}, pair)
	}
}

func TestRemoteDispatchCompensationRetainsConnectionRevision(t *testing.T) {
	review := ReviewedBackendExecution{Org: "org", Project: "sales", Source: "source", Credential: "writer", ConnectionRevision: 4, ProjectUpdatedAt: new(time.Unix(9, 0)), CredentialUpdatedAt: time.Unix(8, 0), SourceUpdatedAt: time.Unix(7, 0)}
	ctx := WithReviewedBackendExecution(t.Context(), review)
	a := &dispatchAuth{auth: datasourcessvc.GitExecutionAuth{CredentialReference: "writer/2"}}
	r := &dispatchRecorder{}
	repo, err := NewRemoteRepositoryManager(a, r)
	require.NoError(t, err)
	op := RepositoryBootstrapOperation{OrganizationSlug: "org", DataSourceSlug: "source", DefaultBranch: "stable"}
	require.ErrorIs(t, repo.ValidateRepository(ctx, "org", "source", "stable"), context.Canceled)
	expected := []RemoteRepositoryRequest{{Reviewed: &review, Auth: a.auth, Action: RepositoryActionValidate, Operation: op}}
	op.Owner, op.Name = "team", "daily"
	result, err := repo.BootstrapRepository(ctx, op)
	require.NoError(t, err)
	require.Equal(t, "seed", result.FirstCommitSHA)
	require.Equal(t, "42", result.RepositoryID)
	expected = append(expected, RemoteRepositoryRequest{Reviewed: &review, Auth: a.auth, Action: RepositoryActionBootstrap, Operation: op})
	op.RepositoryID = result.RepositoryID
	require.ErrorIs(t, repo.DeleteRepository(ctx, op), context.Canceled)
	cleanup := review
	cleanup.Project, cleanup.ProjectUpdatedAt = "", nil
	expected = append(expected, RemoteRepositoryRequest{Reviewed: &cleanup, Auth: a.auth, Action: RepositoryActionDelete, Operation: op})
	require.Equal(t, expected, r.repositories)
	require.Equal(t, &review, ReviewedBackendExecutionFromContext(ctx))
	require.Equal(t, [][2]slug.Slug{{"org", "source"}, {"org", "source"}, {"org", "source"}}, a.lookups)
}

func TestRemoteDispatchRequiresBoundProposalCredentials(t *testing.T) {
	ctx := t.Context()
	a := &dispatchAuth{auth: datasourcessvc.GitExecutionAuth{CredentialsJSON: []byte("test")}}
	executor, err := NewRemoteProposalExecutor(a, &dispatchRecorder{})
	require.NoError(t, err)
	for _, op := range []ProposalOperation{{DelegatedGitHubJobID: 1}, {DelegatedGitJobID: 1}} {
		result, err := executor.PublishProposal(ctx, op)
		require.ErrorIs(t, err, ErrProposalAuthorityInvalid)
		require.Nil(t, result)
	}
	refresh := ProposalRefreshOperation{DelegatedJobID: 1}
	result, err := executor.RefreshProposal(ctx, refresh)
	require.ErrorIs(t, err, ErrProposalAuthorityInvalid)
	require.Nil(t, result)
	require.Empty(t, a.lookups)
	bound, _ := datasourcessvc.WithGitProposalRefreshCredential(ctx, refresh.GitProposalRefreshBinding, func(context.Context, string) error { return nil })
	result, err = executor.RefreshProposal(bound, refresh)
	require.ErrorIs(t, err, ErrProposalAuthorityInvalid)
	require.Nil(t, result)
	require.Len(t, a.lookups, 1)
	require.Equal(t, make([]byte, 4), a.auth.CredentialsJSON)
}

func TestResolvedProposalGuardsRejectStaleInputs(t *testing.T) {
	ctx := t.Context()
	api := &datasourcessvc.GitProviderAPIAccess{ExpiresAt: time.Unix(1, 0)}
	q := RemoteProposalRequest{}
	q.Operation.Authority.AuthoritySource = model.PipelineProposalAuthoritySourceGitLabOAuth
	calls := 0
	check := func(context.Context) error { calls++; return nil }
	for _, access := range []*datasourcessvc.GitProviderAPIAccess{nil, api, {ExpiresAt: time.Now().Add(time.Hour)}} {
		q.Auth.ProviderAPI = access
		result, err := ExecuteResolvedGitProposal(ctx, q, check)
		require.ErrorIs(t, err, ErrProposalAuthorityInvalid)
		require.Nil(t, result)
	}
	require.Equal(t, 1, calls)
	for _, op := range []ProposalOperation{{DelegatedGitJobID: 1}, {DelegatedGitHubJobID: 1}} {
		result, err := ExecuteResolvedGitProposal(ctx, RemoteProposalRequest{Operation: op}, nil)
		require.ErrorIs(t, err, ErrProposalAuthorityInvalid)
		require.Nil(t, result)
	}
	result, err := ExecuteResolvedGitProposalRefresh(ctx, RemoteProposalRefreshRequest{Auth: datasourcessvc.GitExecutionAuth{ProviderAPI: api}})
	require.ErrorIs(t, err, ErrProposalAuthorityInvalid)
	require.Nil(t, result)
}
