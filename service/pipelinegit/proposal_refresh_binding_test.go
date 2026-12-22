package pipelinegit

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/stretchr/testify/require"
)

func TestDelegatedRefreshRejectsChangedDestinationBeforeLookup(t *testing.T) {
	for _, scenario := range []string{"expired", "configuration changed", "credentials malformed", "installation moved", "project changed", "unsupported provider"} {
		t.Run(scenario, func(t *testing.T) {
			access := &datasourcessvc.GitProviderAPIAccess{RepositoryPath: "team/orders", ExpiresAt: time.Now().Add(time.Hour)}
			request := RemoteProposalRefreshRequest{
				Operation: ProposalRefreshOperation{DelegatedJobID: 1, DataSourceSlug: "repo", ProposalID: "7"},
				Auth:      datasourcessvc.GitExecutionAuth{ProviderAPI: access, DataSourceType: model.DataSourceTypeGithub, GitDataSourceSlug: "repo", GitConfigurationHash: "saved", CredentialsJSON: []byte(`{"auth_type":"https","token":"synthetic"}`)},
			}
			op := &request.Operation
			op.Provider = "github"
			op.ConfigDigest = "saved"
			want := error(ErrProposalAuthorityInvalid)
			switch scenario {
			case "expired":
				access.ExpiresAt = time.Unix(1, 0)
			case "configuration changed":
				op.ConfigDigest = "prior"
			case "credentials malformed":
				request.Auth.CredentialsJSON = nil
				want = xerror.InvalidCredentials()
			case "installation moved":
				op.GitHubInstallationID = 1
				op.GitHubRepositoryName = "team/old"
			case "project changed":
				op.Provider = "gitlab"
				request.Auth.DataSourceType = model.DataSourceTypeGitlab
				access.RepositoryPath = "42"
				access.APIBaseURL = "https://192.0.2.1/api/v4"
				op.ProviderRepositoryID = "43"
			case "unsupported provider":
				op.Provider = "git"
				request.Auth.DataSourceType = model.DataSourceTypeGit
			}
			ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return nil })
			result, err := ExecuteResolvedGitProposalRefresh(ctx, request)
			require.ErrorIs(t, err, want)
			require.Nil(t, result)
		})
	}
}

func TestPipelineProposalRefreshDiscardsFailedLookupAndReleasesAuth(t *testing.T) {
	for _, scenario := range []string{"empty id", "resolver failed", "unsupported remote", "lookup failed", "empty response", "retrieved"} {
		t.Run(scenario, func(t *testing.T) {
			resolved, cleaned := 0, 0
			op := ProposalRefreshOperation{ProposalID: " 17 "}
			if scenario == "empty id" {
				op.ProposalID = " "
			}
			e := &proposalExecutor{gitAuthResolver: fakeGitAuthResolver{resolveFn: func(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.GitDataSourceAuth, error) {
				resolved++
				if scenario == "resolver failed" {
					return nil, context.Canceled
				}
				return &datasourcessvc.GitDataSourceAuth{Provider: "git", Cleanup: func() { cleaned++ }}, nil
			}}}
			c := &proposalRevisionClient{}
			if scenario != "unsupported remote" {
				e.provider = &providerProposalAdapter{client: c}
			}
			if scenario == "lookup failed" {
				c.lookupErr = context.Canceled
			}
			if scenario == "retrieved" {
				c.updated = &gitprovider.ProposalRef{ID: "17", HeadSHA: "latest"}
			}
			result, err := e.RefreshProposal(t.Context(), op)
			if scenario == "retrieved" {
				require.NoError(t, err)
				require.Equal(t, "17", result.ProposalID)
				require.Equal(t, "latest", result.BranchHeadSHA)
				require.Equal(t, "17", c.lookupID)
			} else {
				require.Nil(t, result)
				require.Error(t, err)
				switch scenario {
				case "empty id":
					require.ErrorIs(t, err, xerror.InvalidRequired(xerror.RepoFile))
				case "unsupported remote":
					require.ErrorIs(t, err, ErrProviderProposalUnsupported)
				case "lookup failed", "resolver failed":
					require.ErrorIs(t, err, context.Canceled)
				case "empty response":
					require.ErrorIs(t, err, xerror.Unexpected())
				}
			}
			if scenario == "empty id" {
				require.Zero(t, resolved)
			} else {
				require.Equal(t, 1, resolved)
			}
			if scenario == "empty id" || scenario == "resolver failed" {
				require.Zero(t, cleaned)
			} else {
				require.Equal(t, 1, cleaned)
			}
		})
	}
}

func TestPipelineProposalProviderSelectionRequiresCredentialsAndRepository(t *testing.T) {
	executor, err := NewProposalExecutor(nil, nil)
	require.ErrorIs(t, err, xerror.ExecutionUnavailable())
	require.Nil(t, executor)
	executor, err = NewProposalExecutor(staticGitAuthResolver{}, nil)
	require.NoError(t, err)
	e := executor.(*proposalExecutor)
	for _, provider := range []string{"github", "gitlab"} {
		t.Run(provider, func(t *testing.T) {
			repo := "https://" + provider + ".com/team/orders.git"
			client, err := e.resolveProvider(t.Context(), provider, repo, nil)
			require.ErrorIs(t, err, xerror.ExecutionUnavailable())
			require.Nil(t, client)
			env := []string{strings.ToUpper(provider) + "_TOKEN=synthetic"}
			_, err = e.resolveProvider(t.Context(), provider, "invalid", env)
			require.ErrorIs(t, err, xerror.InvalidInput(xerror.RepoFile))
			_, err = e.resolveProvider(t.Context(), "", repo, []string{strings.ToUpper(provider) + "_TOKEN= "})
			require.ErrorIs(t, err, xerror.InvalidCredentials())
		})
	}
}

func TestDelegatedRefreshRejectsNonPublicGitLabAPIForBothCredentialTypes(t *testing.T) {
	access := &datasourcessvc.GitProviderAPIAccess{RepositoryPath: "42", APIBaseURL: "https://192.0.2.1/api/v4"}
	request := RemoteProposalRefreshRequest{Auth: datasourcessvc.GitExecutionAuth{ProviderAPI: access}}
	op := ProposalRefreshOperation{}
	op.Provider = "gitlab"
	op.ProviderRepositoryID = "42"
	for _, oauth := range []bool{false, true} {
		access.OAuth = oauth
		client, err := newProposalRefreshClient(t.Context(), op, request, "synthetic")
		require.ErrorIs(t, err, xerror.Unexpected())
		require.ErrorContains(t, err, "non-public")
		require.Nil(t, client)
	}
}
