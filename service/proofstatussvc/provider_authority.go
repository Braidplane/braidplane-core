package proofstatussvc

import (
	"context"
	"encoding/json"
	"strings"

	gitconnector "github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/proofreceipts"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

func (s *service) boundPublisher(ctx context.Context, queued *queuedPublication, receipt model.ProofReceipt) (context.Context, gitprovider.ProofCheckClient, error) {
	var version string
	check := func(ctx context.Context, expected string) error {
		_, err := s.authorizedPublicationReceipt(ctx, queued, func(ctx context.Context, db postgres.DBTX) error {
			current, err := checkPublicationProvider(ctx, db, queued, receipt, expected)
			if err == nil {
				version = current
			}
			return err
		})
		return err
	}
	if err := check(ctx, ""); err != nil {
		return ctx, nil, err
	}
	binding := *queued.args.Provider
	binding.CredentialVersion = version
	ctx = datasourcessvc.WithGitProofPublicationCredential(ctx, binding, check)
	auth, err := s.auth.ResolveGitExecutionAuth(ctx, receipt.Candidate.OrganizationSlug, receipt.Candidate.ProviderConnectionSlug)
	if err != nil {
		return ctx, nil, err
	}
	if auth == nil || auth.ProviderAPI == nil || auth.GitDataSourceSlug != receipt.Candidate.ProviderConnectionSlug.String() ||
		auth.GitConfigurationHash != binding.ConfigDigest || auth.DataSourceType.String() != binding.Provider {
		return ctx, nil, authorization.ErrQueuedAuthorityLost
	}
	defer clear(auth.CredentialsJSON)
	access := auth.ProviderAPI
	if err := providercall.Check(ctx); err != nil {
		return ctx, nil, err
	}
	var credentials gitconnector.Credentials
	if err := json.Unmarshal(auth.CredentialsJSON, &credentials); err != nil || credentials.AuthType != gitconnector.AuthTypeHTTPS {
		return ctx, nil, xerror.InvalidCredentials().Detail("invalid Proof publication credentials")
	}
	repo := gitprovider.RepositoryRef{Provider: repostore.Provider(binding.Provider)}
	switch repo.Provider {
	case repostore.ProviderGitHub:
		owner, name, ok := strings.Cut(access.RepositoryPath, "/")
		if !ok || owner == "" || name == "" || strings.Contains(name, "/") || access.RepositoryPath != binding.GitHubRepositoryName ||
			access.APIBaseURL != "" || access.ExpiresAt.IsZero() || access.GitHubAppID <= 0 {
			return ctx, nil, authorization.ErrQueuedAuthorityLost
		}
		repo.Owner, repo.Name = owner, name
	case repostore.ProviderGitLab:
		if access.RepositoryPath != binding.ProviderRepositoryID || access.APIBaseURL == "" || !access.OAuth {
			return ctx, nil, authorization.ErrQueuedAuthorityLost
		}
		repo.ProjectPath = access.RepositoryPath
	default:
		return ctx, nil, authorization.ErrQueuedAuthorityLost
	}
	publisher, err := s.newBoundPublisher(ctx, gitprovider.Config{BaseURL: access.APIBaseURL}, gitprovider.Credentials{Token: credentials.Token, GitHubAppID: access.GitHubAppID}, repo)
	return ctx, publisher, err
}

func checkPublicationProvider(ctx context.Context, db postgres.DBTX, queued *queuedPublication, receipt model.ProofReceipt, expected string) (string, error) {
	args := queued.args
	var current proofreceipts.PublicationProvider
	var err error
	if args.StandingMappingID > 0 {
		current, err = proofreceipts.FindStandingPublicationProvider(ctx, db, args.Organization, args.Receipt, args.StandingMappingID)
	} else {
		enabled, eligibilityErr := queued.repo.DelegatedPublicationEnabled(ctx, db, args.Organization, args.Receipt, queued.id)
		if eligibilityErr != nil {
			return "", eligibilityErr
		}
		if !enabled {
			return "", authorization.ErrQueuedAuthorityLost
		}
		current, err = proofreceipts.FindPublicationProvider(ctx, db, args.Organization, args.Receipt)
	}
	if xerror.Is(err, proofreceipts.ErrReceiptNotFound) {
		return "", authorization.ErrQueuedAuthorityLost
	}
	if err != nil {
		return "", err
	}
	current.Binding.CredentialVersion = args.Provider.CredentialVersion
	if current.Binding != *args.Provider || current.Source != receipt.Candidate.ProviderConnectionSlug {
		return "", authorization.ErrQueuedAuthorityLost
	}
	previous, err := proofreceipts.PublicationCredentialVersion(ctx, db, queued.id)
	if xerror.Is(err, proofreceipts.ErrReceiptNotFound) {
		return "", authorization.ErrQueuedAuthorityLost
	}
	if err != nil {
		return "", err
	}
	if expected == "" {
		expected = previous
	}
	actual := credentialssvc.RuntimeCredentialVersion(current.CredentialSlug, current.CredentialUpdatedAt)
	if actual != expected || !strings.HasPrefix(previous, current.CredentialSlug.String()+"/") {
		return "", authorization.ErrQueuedAuthorityLost
	}
	if previous != expected {
		if args.Provider.Provider != "gitlab" {
			return "", authorization.ErrQueuedAuthorityLost
		}
		advanced, err := proofreceipts.AdvancePublicationCredentialVersion(ctx, db, queued.id, previous, actual)
		if err != nil {
			return "", err
		}
		if !advanced {
			return "", authorization.ErrQueuedAuthorityLost
		}
	}
	return actual, nil
}
