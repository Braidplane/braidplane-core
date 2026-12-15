package datasourcessvc

import (
	"context"
	"encoding/json"
	"net/url"
	"strconv"
	"strings"
	"time"

	gitconnector "github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	repods "github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/service/githubappsvc"
)

type githubProposalCredentialKey struct{}

type githubProposalCredential struct {
	authority model.PipelineProposalAuthorityPayload
	binding   model.GitHubProposalBinding
	authorize func(context.Context) error
}

var ErrGitHubProposalCredentialDenied = xerror.New(xerror.KindForbidden, "GITHUB_PROPOSAL_CREDENTIAL_DENIED", "GitHub proposal credential binding changed")

func WithGitHubProposalCredential(ctx context.Context, authority model.PipelineProposalAuthorityPayload, binding model.GitHubProposalBinding, authorize func(context.Context) error) context.Context {
	return context.WithValue(ctx, githubProposalCredentialKey{}, githubProposalCredential{authority, binding, authorize})
}

func HasGitHubProposalCredentialCheck(ctx context.Context, authority model.PipelineProposalAuthorityPayload) bool {
	guard, ok := ctx.Value(githubProposalCredentialKey{}).(githubProposalCredential)
	return ok && guard.authorize != nil && guard.authority == authority
}

func (s *service) resolveGitHubProposalAuth(ctx context.Context, org slug.Slug, ds *repods.DataSource, expected githubProposalCredential) (*GitExecutionAuth, error) {
	config, managed := managedProviderGitConfig(ds)
	binding, authority := expected.binding, expected.authority
	if !managed || ds.Type != model.DataSourceTypeGithub || !ds.IsActive || ds.ReadOnly ||
		ds.Credential == nil || ds.Credential.Kind != "static_secret" || ds.Credential.Status != "active" || ds.Credential.RevokedAt != nil ||
		ds.Credential.Slug.String() != binding.CredentialSlug || ds.Credential.UpdatedAt.UTC().Format(time.RFC3339Nano) != binding.CredentialRevision ||
		model.GitConfigurationHash(ds.Config) != binding.ConfigurationHash || config.Repository.ID != authority.ProviderRepositoryID {
		return nil, ErrGitHubProposalCredentialDenied
	}
	if err := s.connectorRegistry.Require(ds.Type, storedConnectorMethod(ds.Type, ds.Credential)); err != nil {
		return nil, err
	}
	repositoryName, ok := strings.CutPrefix(binding.Repository, "github.com/")
	if !ok {
		return nil, ErrGitHubProposalCredentialDenied
	}
	installationID, _ := strconv.ParseInt(binding.InstallationID, 10, 64)
	accountID, _ := strconv.ParseInt(authority.ProviderAccountID, 10, 64)
	repositoryID, _ := strconv.ParseInt(authority.ProviderRepositoryID, 10, 64)
	manager, ok := s.githubApps.(interface {
		TokenForProposal(context.Context, slug.Slug, githubappsvc.ProposalTokenScope) (githubappsvc.InstallationToken, error)
	})
	if !ok {
		return nil, ErrGitHubProposalCredentialDenied
	}
	ctx = providercall.WithCheck(ctx, expected.authorize)
	token, err := manager.TokenForProposal(ctx, org, githubappsvc.ProposalTokenScope{
		InstallationID: installationID, AccountID: accountID, RepositoryID: repositoryID,
		RepositoryName: repositoryName, Authorize: expected.authorize,
	})
	if xerror.Is(err, githubappsvc.ErrInvalidInstall) {
		return nil, ErrGitHubProposalCredentialDenied
	}
	if err != nil {
		return nil, err
	}
	current := gitHubProposalAuthority(ds, &token)
	if current == nil || token.InstallationID != installationID {
		return nil, ErrGitHubProposalCredentialDenied
	}
	current.Authority.ID = authority.ID
	if current.Authority.Payload() != authority {
		return nil, ErrGitHubProposalCredentialDenied
	}
	runtimeConfig, credentials, err := managedGitHubPayload(config.BasePath, repositoryName, token.Token, "")
	if err != nil {
		return nil, err
	}
	return &GitExecutionAuth{
		GitConfigurationHash: binding.ConfigurationHash, GitWritable: true, GitDataSourceSlug: ds.Slug.String(),
		GitCredentialSlug: binding.CredentialSlug, GitCredentialRevision: binding.CredentialRevision,
		CredentialReference: binding.CredentialSlug + "/" + binding.CredentialRevision,
		DataSourceType:      ds.Type, ConfigJSON: runtimeConfig, CredentialsJSON: credentials,
		GitHubContentsPermission: gitHubContentsPermission(&token), GitHubProposalAuthority: current,
	}, nil
}

func managedGitHubPayload(basePath, fullName, token, branch string) ([]byte, []byte, error) {
	cloneURL := url.URL{Scheme: "https", Host: "github.com", Path: "/" + fullName + ".git"}
	config, err := json.Marshal(gitconnector.Config{RepoURL: cloneURL.String(), BasePath: basePath, DefaultBranch: branch})
	if err != nil {
		return nil, nil, xerror.Unexpected().With(err)
	}
	credentials, err := json.Marshal(gitconnector.Credentials{AuthType: gitconnector.AuthTypeHTTPS, Username: "x-access-token", Token: token})
	return config, credentials, err
}

// GitHubProposalAuthority contains only verified, credential-safe binding metadata.
type GitHubProposalAuthority struct {
	CredentialSlug slug.Slug                       `json:"credential_slug"`
	Authority      model.PipelineProposalAuthority `json:"authority"`
}

func gitHubContentsPermission(token *githubappsvc.InstallationToken) *string {
	if token == nil {
		return nil
	}
	return &token.ContentsPermission
}

func gitHubProposalAuthority(ds *repods.DataSource, token *githubappsvc.InstallationToken) *GitHubProposalAuthority {
	if token == nil || token.ContentsPermission != "write" || token.PullRequestsPermission != "write" {
		return nil
	}
	return verifiedGitHubProposalIdentity(ds, token)
}

func verifiedGitHubProposalIdentity(ds *repods.DataSource, token *githubappsvc.InstallationToken) *GitHubProposalAuthority {
	config, managed := managedProviderGitConfig(ds)
	if !managed || ds.Type != model.DataSourceTypeGithub || !ds.IsActive || ds.ReadOnly ||
		ds.Credential == nil || ds.Credential.Status != "active" || ds.Credential.RevokedAt != nil ||
		token == nil || token.Token == "" || !token.ExpiresAt.After(time.Now()) ||
		token.InstallationID <= 0 || token.AccountID <= 0 || token.PrincipalID <= 0 || token.PrincipalLogin == "" {
		return nil
	}
	return &GitHubProposalAuthority{
		CredentialSlug: ds.Credential.Slug,
		Authority: model.PipelineProposalAuthority{
			PublicationMode:           model.PipelineProposalModeOrganizationService,
			ProviderHost:              "github.com",
			ProviderAccountID:         strconv.FormatInt(token.AccountID, 10),
			ProviderRepositoryID:      config.Repository.ID,
			ProviderCredentialID:      strconv.FormatInt(token.InstallationID, 10),
			ExecutingPrincipalID:      strconv.FormatInt(token.PrincipalID, 10),
			ExecutingPrincipalDisplay: token.PrincipalLogin,
			AuthoritySource:           "github_app_installation",
		},
	}
}
