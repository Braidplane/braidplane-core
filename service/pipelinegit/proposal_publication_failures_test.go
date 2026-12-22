package pipelinegit

import (
	"context"
	"strings"
	"testing"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/stretchr/testify/require"
)

type proposalWriteFailure struct{ *recordingOperationRepoStore }

func (s proposalWriteFailure) WriteFile(context.Context, string, []byte, string) error {
	return xerror.Forbidden(xerror.RepoFile)
}

type proposalPreflightFailure struct{ *recordingRemoteGit }

func (r proposalPreflightFailure) CheckRemote(context.Context, string, []string) error {
	return context.Canceled
}

func TestPipelineProposalStopsBeforeReviewOnRepositoryFailure(t *testing.T) {
	for _, scenario := range []string{"preflight", "clone", "read", "write", "delegated push", "superseded head", "missing base", "missing branch", "missing authority", "unsupported mode", "missing check", "delegated installation missing", "revoked before read", "revoked before clone", "revoked before fallback"} {
		t.Run(scenario, func(t *testing.T) {
			repo := &recordingOperationRepoStore{readContent: []byte("original")}
			provider := &recordingProposalProvider{}
			e := newTestProposalExecutor(provider, repo)
			remote := e.remoteGit.(*recordingRemoteGit)
			e.resolveHead = func(context.Context, string) *string { return ptrString("current") }
			op := ProposalOperation{Authority: testProposalAuthority("github.com"), BranchName: "braidplane/sales", Path: "sales.yaml", Content: []byte("replacement")}
			var want error
			switch scenario {
			case "preflight":
				e.remoteGit = proposalPreflightFailure{remote}
				want = context.Canceled
			case "clone":
				remote.cloneErrByBranch = map[string]error{op.BranchName: context.Canceled, "main": context.Canceled}
				want = context.Canceled
			case "read":
				repo.readErr = context.Canceled
				want = context.Canceled
			case "write":
				remote.repoStore = proposalWriteFailure{repo}
				want = xerror.Forbidden(xerror.RepoFile)
			case "delegated push":
				op.DelegatedGitJobID = 1
				remote.pushErr = context.Canceled
				want = gitprovider.ErrProposalWriteUncertain
			case "superseded head":
				op.ExpectedHeadSHA = ptrString("previous")
				want = ErrProposalBranchHeadConflict
			case "missing base":
				op.BaseRef = ptrString("refs/heads/")
				want = xerror.InvalidRequired(xerror.RepoFile)
			case "missing branch":
				op.BranchName = " "
				want = xerror.InvalidRequired(xerror.RepoFile)
			case "missing authority":
				op.Authority.ID = 0
				want = ErrProposalAuthorityInvalid
			case "unsupported mode":
				op.Authority.PublicationMode = "unknown"
				want = ErrProposalAuthorityInvalid
			case "missing check":
				e.beforeMutation = nil
				want = ErrProposalAuthorityInvalid
			case "delegated installation missing":
				op.DelegatedGitHubJobID = 1
				want = ErrProposalAuthorityInvalid
			case "revoked before read", "revoked before clone", "revoked before fallback":
				op.DelegatedGitJobID = 1
				remote.cloneErrByBranch = map[string]error{op.BranchName: repostore.ErrFileNotFound}
				checks := 0
				revokeAt := map[string]int{"revoked before read": 2, "revoked before clone": 3, "revoked before fallback": 4}[scenario]
				e.beforeMutation = func(context.Context) error {
					checks++
					if checks >= revokeAt {
						return context.Canceled
					}
					return nil
				}
				want = context.Canceled
			}
			result, err := e.PublishProposal(t.Context(), op)
			require.ErrorIs(t, err, want)
			require.Nil(t, result)
			require.Zero(t, provider.upsertCalls)
			if scenario == "superseded head" {
				require.ErrorContains(t, err, "expected previous, found current")
			}
			if scenario == "delegated push" {
				require.Equal(t, 1, remote.pushCalls)
				require.Equal(t, op.Content, repo.writtenContent)
			} else {
				require.Zero(t, remote.pushCalls)
				require.Empty(t, repo.writtenPath)
			}
			if scenario == "revoked before fallback" {
				require.Equal(t, op.BranchName, remote.clonedBranch)
			}
		})
	}
}

func TestPipelineProposalGitLabReviewMustMatchPushedBranch(t *testing.T) {
	for _, scenario := range []string{"lagging head", "other branch", "missing guard", "review failed", "authority lost"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return nil })
			authority := testProposalAuthority("gitlab.com")
			authority.AuthoritySource = model.PipelineProposalAuthoritySourceGitLabOAuth
			authority.PublicationMode = model.PipelineProposalModeOrganizationService
			authority.GitBaseRef = "refs/heads/main"
			authority.GitDataSourceSlug = "repo"
			authority.GitRepository = "gitlab.com/acme/pipelines"
			authority.ProviderRepositoryID = "42"
			op := ProposalOperation{Authority: authority, BranchName: "braidplane/sales", DataSourceSlug: "repo", Content: []byte("new"), Path: "sales.yaml"}
			provider := &recordingProposalProvider{result: ProposalResult{Provider: "gitlab", ProposalID: "7", ProposalURL: "https://gitlab.com/acme/pipelines/-/merge_requests/7", ProposalState: "open", BranchName: op.BranchName, BranchHeadSHA: strings.Repeat("a", 40)}}
			repo := &recordingOperationRepoStore{}
			e := newTestProposalExecutor(provider, repo)
			e.gitAuthResolver = fakeGitAuthResolver{resolveFn: func(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.GitDataSourceAuth, error) {
				return &datasourcessvc.GitDataSourceAuth{Provider: "gitlab", GitWritable: true, GitDataSourceSlug: "repo", DefaultBranch: "main", RepoURL: "https://gitlab.com/acme/pipelines.git"}, nil
			}}
			remote := e.remoteGit.(*recordingRemoteGit)
			head := strings.Repeat("b", 40)
			e.resolveHead = func(context.Context, string) *string {
				if remote.pushCalls == 0 {
					return &provider.result.BranchHeadSHA
				}
				return &head
			}
			var want error
			switch scenario {
			case "other branch":
				provider.result.BranchName = "other"
				want = gitprovider.ErrProposalWriteUncertain
			case "missing guard":
				ctx = t.Context()
				want = ErrProposalAuthorityInvalid
			case "review failed":
				provider.err = context.Canceled
				want = ErrProposalReviewIncomplete
			case "authority lost":
				provider.err = ErrProposalAuthorityInvalid
				want = ErrProposalAuthorityInvalid
			}
			result, err := e.PublishProposal(ctx, op)
			if want != nil {
				require.ErrorIs(t, err, want)
				require.Nil(t, result)
			} else {
				require.NoError(t, err)
				require.Equal(t, head, result.BranchHeadSHA)
				require.Equal(t, "7", result.ProposalID)
			}
			if scenario == "missing guard" {
				require.Zero(t, remote.pushCalls)
				require.Zero(t, provider.upsertCalls)
				return
			}
			require.Equal(t, 1, remote.pushCalls)
			require.Equal(t, "HEAD:refs/heads/"+op.BranchName, remote.pushedOptions.Refspec)
			require.Equal(t, "42", provider.request.RepositoryID)
		})
	}
}

type proposalRevisionClient struct {
	reviewClientStub
	updated   *gitprovider.ProposalRef
	updateID  string
	lookupID  string
	lookupErr error
}

func (c *proposalRevisionClient) UpdateProposal(_ context.Context, req gitprovider.ProposalUpdateRequest) (*gitprovider.ProposalRef, error) {
	c.updateID = req.ProposalID
	if c.updated == nil {
		return nil, context.Canceled
	}
	return c.updated, nil
}

func (c *proposalRevisionClient) GetProposal(_ context.Context, req gitprovider.ProposalGetRequest) (*gitprovider.ProposalRef, error) {
	c.lookupID = req.ProposalID
	return c.updated, c.lookupErr
}

func TestPipelineProposalAdapterRetainsOnlyBoundReview(t *testing.T) {
	req := ProviderProposalRequest{RepositoryID: "42", BranchName: "braidplane/orders", BaseRef: "refs/heads/main", BeforeMutation: func(context.Context) error { return nil }}
	ref := gitprovider.ProposalRef{RepositoryID: "42", ID: "17", SourceBranch: req.BranchName, TargetBranch: "main", HeadSHA: "saved"}
	changed := ref
	changed.ID = "18"
	other := ref
	other.RepositoryID = "43"
	for _, tc := range []struct {
		name     string
		existing []gitprovider.ProposalRef
		reply    *gitprovider.ProposalRef
		updateID string
		creates  int
		want     error
	}{
		{"ambiguous", []gitprovider.ProposalRef{ref, changed}, nil, "", 0, ErrProposalAuthorityInvalid},
		{"wrong repository", []gitprovider.ProposalRef{other}, nil, "", 0, ErrProposalAuthorityInvalid},
		{"failed update", []gitprovider.ProposalRef{ref}, nil, "17", 0, context.Canceled},
		{"different review", []gitprovider.ProposalRef{ref}, &changed, "17", 0, gitprovider.ErrProposalWriteUncertain},
		{"wrong creation target", nil, &other, "", 1, gitprovider.ErrProposalWriteUncertain},
		{"retained", []gitprovider.ProposalRef{ref}, &ref, "17", 0, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &proposalRevisionClient{reviewClientStub: reviewClientStub{refs: tc.existing, created: tc.reply}, updated: tc.reply}
			adapter := providerProposalAdapter{client: c}
			result, err := adapter.UpsertProposal(t.Context(), req)
			if tc.want != nil {
				require.ErrorIs(t, err, tc.want)
				require.Nil(t, result)
			} else {
				require.NoError(t, err)
				require.Equal(t, "17", result.ProposalID)
				require.Equal(t, "saved", result.BranchHeadSHA)
			}
			require.Equal(t, tc.updateID, c.updateID)
			require.Equal(t, tc.creates, c.calls)
		})
	}
}

func TestPipelineProposalFailureReleasesResolvedCredentials(t *testing.T) {
	for _, scenario := range []string{"resolution failed", "missing token", "incomplete plain Git authority", "unavailable head"} {
		t.Run(scenario, func(t *testing.T) {
			op := ProposalOperation{Authority: testProposalAuthority("github.com"), DataSourceSlug: "repo", BranchName: "braidplane/orders", Content: []byte("updated"), Path: "orders.yaml"}
			cleaned := 0
			auth := datasourcessvc.GitDataSourceAuth{Provider: "github", DefaultBranch: "main", RepoURL: "https://github.com/team/orders.git", Cleanup: func() { cleaned++ }}
			repo := &recordingOperationRepoStore{}
			remote := &recordingRemoteGit{repoStore: repo}
			e := &proposalExecutor{
				remoteGit: remote, beforeMutation: func(context.Context) error { return nil }, resolveHead: func(context.Context, string) *string { return nil },
				gitAuthResolver: fakeGitAuthResolver{resolveFn: func(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.GitDataSourceAuth, error) {
					if scenario == "resolution failed" {
						return nil, context.Canceled
					}
					return &auth, nil
				}},
			}
			var want error
			switch scenario {
			case "resolution failed":
				want = context.Canceled
			case "missing token":
				want = xerror.ExecutionUnavailable()
			case "incomplete plain Git authority":
				op.Authority = model.PipelineProposalAuthorityPayload{PublicationMode: model.PipelineProposalModeRepositoryCredential}
				want = ErrProposalAuthorityInvalid
			case "unavailable head":
				p, _, resolver := applicationFixture(t)
				op.Authority = p.Authority
				plain, err := resolver.ResolveGitAuth(t.Context(), p.Organization, p.DataSource)
				require.NoError(t, err)
				plain.Cleanup = auth.Cleanup
				auth = *plain
				want = xerror.Unexpected()
			}
			result, err := e.PublishProposal(t.Context(), op)
			require.ErrorIs(t, err, want)
			require.Nil(t, result)
			if scenario == "unavailable head" {
				require.Equal(t, 1, remote.pushCalls)
				require.ErrorIs(t, result.ValidatePublication(op.Authority, op.BranchName), xerror.Unexpected())
			} else {
				require.Zero(t, remote.pushCalls)
			}
			if scenario == "missing token" || scenario == "unavailable head" {
				require.Equal(t, 1, cleaned)
			} else {
				require.Zero(t, cleaned)
			}
		})
	}
}
