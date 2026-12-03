package pipelinegit

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	gitconnector "github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	githubprovider "github.com/Braidplane/braidplane-core/pkg/gitprovider/github"
	gitlabprovider "github.com/Braidplane/braidplane-core/pkg/gitprovider/gitlab"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func executeDelegatedProposalRefresh(ctx context.Context, request RemoteProposalRefreshRequest) (*ProposalResult, error) {
	op, auth := request.Operation, request.Auth
	access := auth.ProviderAPI
	if !providercall.HasCheck(ctx) || access == nil || op.Provider != auth.DataSourceType.String() ||
		op.ConfigDigest != auth.GitConfigurationHash || op.DataSourceSlug.String() != auth.GitDataSourceSlug ||
		(!access.ExpiresAt.IsZero() && !access.ExpiresAt.After(time.Now())) {
		return nil, ErrProposalAuthorityInvalid
	}
	if err := providercall.Check(ctx); err != nil {
		return nil, err
	}
	var credentials gitconnector.Credentials
	if err := json.Unmarshal(auth.CredentialsJSON, &credentials); err != nil || credentials.AuthType != gitconnector.AuthTypeHTTPS {
		return nil, xerror.InvalidCredentials().Detail("invalid proposal refresh credentials")
	}
	client, err := newProposalRefreshClient(ctx, op, request, credentials.Token)
	if err != nil {
		return nil, err
	}
	ref, err := client.GetProposal(ctx, gitprovider.ProposalGetRequest{ProposalID: op.ProposalID})
	if err != nil {
		return nil, sanitizeProviderError(err)
	}
	if err := providercall.Check(ctx); err != nil {
		return nil, err
	}
	if ref == nil || ref.ID != op.ProposalID || string(ref.Provider) != op.Provider ||
		(op.ProviderRepositoryID != "" && ref.RepositoryID != op.ProviderRepositoryID) ||
		(op.BranchName != "" && ref.SourceBranch != op.BranchName) {
		return nil, ErrProposalAuthorityInvalid
	}
	if ref.HeadSHA == "" || ref.URL == "" || (ref.State != gitprovider.ProposalStateOpen && ref.State != gitprovider.ProposalStateClosed && ref.State != gitprovider.ProposalStateMerged) {
		return nil, xerror.ExecutionUnavailable().Detail("provider proposal response is incomplete")
	}
	return proposalResultFromRef(ref)
}

func newProposalRefreshClient(ctx context.Context, op ProposalRefreshOperation, request RemoteProposalRefreshRequest, token string) (gitprovider.ProposalClient, error) {
	access := request.Auth.ProviderAPI
	creds := gitprovider.Credentials{Token: token}
	switch op.Provider {
	case providerGitHub:
		owner, name, ok := strings.Cut(access.RepositoryPath, "/")
		if !ok || owner == "" || name == "" || strings.Contains(name, "/") || access.APIBaseURL != "" ||
			(op.GitHubInstallationID > 0 && (access.RepositoryPath != op.GitHubRepositoryName || access.ExpiresAt.IsZero())) {
			return nil, ErrProposalAuthorityInvalid
		}
		repo := gitprovider.RepositoryRef{Provider: repostore.ProviderGitHub, Owner: owner, Name: name}
		return githubprovider.New(ctx, gitprovider.Config{}, creds, repo)
	case providerGitLab:
		if access.RepositoryPath == "" || (access.APIBaseURL != "" && access.RepositoryPath != op.ProviderRepositoryID) {
			return nil, ErrProposalAuthorityInvalid
		}
		repo := gitprovider.RepositoryRef{Provider: repostore.ProviderGitLab, ProjectPath: access.RepositoryPath}
		config := gitprovider.Config{BaseURL: access.APIBaseURL}
		if access.OAuth {
			return gitlabprovider.NewOAuth(ctx, config, creds, repo)
		}
		return gitlabprovider.New(ctx, config, creds, repo)
	default:
		return nil, ErrProposalAuthorityInvalid
	}
}
