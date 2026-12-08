package datasourcessvc

import (
	"context"
	"encoding/json"
	"strconv"

	gitconnector "github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/mcpauth"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
)

type DelegatedGitLabProofWebhookSetup interface {
	EnsureDelegatedProofWebhook(context.Context, slug.Slug, slug.Slug, string) error
}

func (d ServiceWithLogging) EnsureDelegatedProofWebhook(ctx context.Context, org, source slug.Slug, expectedRepositoryID string) error {
	setup, ok := d._base.(DelegatedGitLabProofWebhookSetup)
	if !ok {
		return xerror.Unavailable(xerror.DataSource).Detail("delegated GitLab Proof webhook setup is unavailable")
	}
	return setup.EnsureDelegatedProofWebhook(ctx, org, source, expectedRepositoryID)
}

func (s *service) EnsureDelegatedProofWebhook(ctx context.Context, org, source slug.Slug, expectedRepositoryID string) error {
	manager, ok := s.gitLabWebhooks.(interface {
		EnsureBound(context.Context, slug.Slug, slug.Slug, int64, string, string) error
	})
	if !ok {
		return xerror.Unavailable(xerror.DataSource).Detail("delegated GitLab Proof webhook setup is unavailable")
	}
	projectID, err := strconv.ParseInt(expectedRepositoryID, 10, 64)
	if err != nil || projectID <= 0 {
		return authorization.ErrQueuedAuthorityLost
	}
	admitted, err := s.findRepoDataSource(ctx, org, source)
	if err != nil {
		return err
	}
	managed, ok := managedProviderGitConfig(admitted)
	if !ok || admitted.Type != model.DataSourceTypeGitlab || !admitted.IsActive || managed.Repository.ID != expectedRepositoryID ||
		admitted.Credential == nil || admitted.Credential.Kind != credentialssvc.CredentialKindOAuth2Grant.String() {
		return authorization.ErrQueuedAuthorityLost
	}
	binding := model.GitProviderBinding{
		Provider: "gitlab", ProviderRepositoryID: expectedRepositoryID, ConfigDigest: model.GitConfigurationHash(admitted.Config),
		CredentialVersion: credentialssvc.RuntimeCredentialVersion(admitted.Credential.Slug, admitted.Credential.UpdatedAt),
	}
	input := authorization.QueuedActorInput(authorization.Input{
		Operation: authorization.OperationEnableDataSourceProof, OrgSlug: &org, Resource: model.ResourceDataSources, Action: model.Update,
		Target: model.AuthorizationTarget{Kind: "datasources", Slug: source},
	}, authorization.DelegatedActor(ctx))
	parent := ctx
	var origin mcpauth.QueuedAuthorization
	check := func(ctx context.Context, version string) error {
		if err := providercall.Check(parent); err != nil {
			return err
		}
		return s.txm.RunRead(postgres.WithoutTransaction(ctx), func(ctx context.Context, db postgres.DBTX) error {
			currentOrigin, err := authorization.DelegatedGitLabProofWebhookBinding(ctx, db, input)
			if err != nil {
				return err
			}
			current, err := s.repo.FindBySlug(ctx, db, org, source)
			if err != nil {
				return err
			}
			if (origin.GrantID > 0 && currentOrigin != origin) || !sameGitBranchSource(admitted, current, version, binding.ConfigDigest) {
				return authorization.ErrQueuedAuthorityLost
			}
			origin = currentOrigin
			return nil
		})
	}
	ctx, guard := withGitProviderCredential(ctx, binding, "", check)
	auth, err := s.resolveBoundGitProviderAuth(ctx, org, admitted, guard)
	if err != nil {
		return err
	}
	defer clear(auth.CredentialsJSON)
	var credentials gitconnector.Credentials
	if auth.ProviderAPI == nil || !auth.ProviderAPI.OAuth || auth.ProviderAPI.RepositoryPath != expectedRepositoryID ||
		json.Unmarshal(auth.CredentialsJSON, &credentials) != nil || credentials.Token == "" {
		return authorization.ErrQueuedAuthorityLost
	}
	return manager.EnsureBound(ctx, org, source, projectID, auth.ProviderAPI.APIBaseURL, credentials.Token)
}
