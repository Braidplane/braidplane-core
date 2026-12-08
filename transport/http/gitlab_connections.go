package http

import (
	"context"
	"fmt"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/ptr"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/gofiber/fiber/v3"
)

func organizationGitLabOwner(org slug.Slug) credentialssvc.CredentialOwner {
	return credentialssvc.CredentialOwner{Kind: credentialssvc.CredentialOwnerKindOrganizationGitLab, OrgSlug: org}
}

func (s *server) GetOrganizationGitLabConnection(c fiber.Ctx, orgParam api.SlugParam) error {
	org, err := githubAppOrg(c, s, orgParam, model.Read)
	if err != nil {
		return err
	}
	connection, err := s.readOrganizationGitLabConnection(c.Context(), org)
	if xerror.Is(err, credentialssvc.ErrCredentialNotFound) {
		return c.SendStatus(fiber.StatusNoContent)
	}
	if err != nil {
		return mapServiceError(err)
	}
	c.Set("Cache-Control", "no-store")
	return c.JSON(connection)
}

func (s *server) readOrganizationGitLabConnection(ctx context.Context, org slug.Slug) (*api.CredentialMetadata, error) {
	connection, err := s.credentialsService.GetOrganizationGitLabConnection(ctx, org)
	if err != nil {
		return nil, err
	}
	result := organizationGitLabMetadataToHTTP(ctx, connection.Credential)
	return &result, nil
}

func organizationGitLabMetadataToHTTP(ctx context.Context, metadata credentialssvc.CredentialMetadata) api.CredentialMetadata {
	if authorization.DelegatedSource(ctx) != "" {
		metadata.OAuth.FailureCode = ""
		metadata.OAuth.FailureMessage = ""
	}
	return credentialMetadataToHTTP(metadata)
}

func (s *server) StartOrganizationGitLabAuthorization(c fiber.Ctx, orgParam api.SlugParam) error {
	org, err := githubAppOrg(c, s, orgParam, model.Update)
	if err != nil {
		return err
	}
	var request api.StartOrganizationGitLabAuthorizationJSONBody
	if err := c.Bind().Body(&request); err != nil {
		return fiber.ErrBadRequest
	}
	if err := chargeAuthorizedOrganizationAbuseControl(c, org.String(), "credential.mutation", true); err != nil {
		return err
	}
	connection, err := s.credentialsService.CreateOrganizationGitLabConnection(c.Context(), credentialssvc.CreateOrganizationGitLabConnectionParams{OrganizationSlug: org, Provider: "gitlab", Actor: s.eventActor(c)})
	if err != nil {
		return mapServiceError(err)
	}
	intent := credentialssvc.OAuthInstallIntentRotate
	if connection.Credential.Status == credentialssvc.CredentialStatusPending {
		intent = credentialssvc.OAuthInstallIntentCreate
	}
	install, err := s.credentialsService.StartOAuthInstall(c.Context(), credentialssvc.StartOAuthInstallParams{Owner: organizationGitLabOwner(org), Provider: "gitlab", Intent: intent, IncludeWriteScopes: request.IncludeWriteScopes, MoreTime: ptr.Value(request.MoreTime), Actor: s.eventActor(c)})
	if err != nil {
		return mapServiceError(err)
	}
	return c.Status(fiber.StatusCreated).JSON(providerInstallToHTTP(install))
}

func (s *server) DisconnectOrganizationGitLabConnection(c fiber.Ctx, orgParam api.SlugParam) error {
	org, err := githubAppOrg(c, s, orgParam, model.Update)
	if err != nil {
		return err
	}
	if err := chargeAuthorizedOrganizationAbuseControl(c, org.String(), "credential.mutation", true); err != nil {
		return err
	}
	metadata, err := s.disconnectOrganizationGitLabConnection(c.Context(), org, s.eventActor(c))
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(metadata)
}

func (s *server) disconnectOrganizationGitLabConnection(ctx context.Context, org slug.Slug, actor model.EventActor) (api.CredentialMetadata, error) {
	metadata, err := s.credentialsService.Revoke(ctx, credentialssvc.RevokeParams{Owner: organizationGitLabOwner(org), Actor: actor})
	if err != nil {
		return api.CredentialMetadata{}, err
	}
	return organizationGitLabMetadataToHTTP(ctx, metadata), nil
}

func (s *server) RefreshOrganizationGitLabConnection(c fiber.Ctx, orgParam api.SlugParam) error {
	org, err := slug.New(orgParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid organization slug: %v", err))
	}
	if authorization.DelegatedSource(c.Context()) == "" {
		if err := s.canOrgUserSession(c, org, model.Update, model.ResourceOrganizations); err != nil {
			return err
		}
	} else if err := s.canOrg(c, org, model.Update, model.ResourceOrganizations); err != nil {
		return err
	}
	if err := chargeAuthorizedOrganizationAbuseControl(c, org.String(), "credential.mutation", true); err != nil {
		return err
	}
	metadata, err := s.refreshOrganizationGitLabConnection(c.Context(), org, reqctx.AuditActor(c.Context()))
	if err != nil {
		return mapServiceErrorContext(c.Context(), err)
	}
	c.Set(fiber.HeaderCacheControl, "no-store")
	return c.JSON(metadata)
}

func (s *server) refreshOrganizationGitLabConnection(ctx context.Context, org slug.Slug, actor model.EventActor) (api.CredentialMetadata, error) {
	if !s.mcpGitLabRepositoryDiscoveryAvailable() {
		return api.CredentialMetadata{}, credentialssvc.ErrProviderNotConfigured
	}
	metadata, err := s.credentialsService.Refresh(ctx, credentialssvc.RefreshGrantParams{Owner: organizationGitLabOwner(org), Actor: actor})
	if err != nil {
		return api.CredentialMetadata{}, err
	}
	return organizationGitLabMetadataToHTTP(ctx, metadata), nil
}

func (s *server) ListOrganizationGitLabRepositories(c fiber.Ctx, orgParam api.SlugParam) error {
	org, err := slug.New(orgParam)
	if err != nil {
		return fiber.ErrBadRequest
	}
	if err := s.canOrg(c, org, model.Read, model.ResourceDataSources); err != nil {
		return err
	}
	response, err := s.listOrganizationGitLabRepositories(c.Context(), org)
	if err != nil {
		return mapServiceError(err)
	}
	c.Set("Cache-Control", "no-store")
	return c.JSON(response)
}

func (s *server) listOrganizationGitLabRepositories(ctx context.Context, org slug.Slug) (api.ProviderRepositoryListResponse, error) {
	repositories, err := s.credentialsService.ListOrganizationGitLabRepositories(ctx, org)
	if err != nil {
		return api.ProviderRepositoryListResponse{}, err
	}
	response := api.ProviderRepositoryListResponse{Repositories: make([]api.ProviderRepository, 0, len(repositories))}
	for _, repository := range repositories {
		response.Repositories = append(response.Repositories, api.ProviderRepository{Id: repository.ID, Name: repository.Name, FullName: repository.FullName, WebUrl: repository.WebURL, DefaultBranch: optionalMetadataString(repository.DefaultBranch)})
	}
	return response, nil
}

func (s *server) AttachDataSourceOrganizationGitLabConnection(c fiber.Ctx, orgParam api.SlugParam, dsParam api.DataSourceSlugParam) error {
	org, ds, err := credentialOwnerSlugs(orgParam, dsParam)
	if err != nil {
		return err
	}
	if err := s.canOrg(c, org, model.Update, model.ResourceDataSources); err != nil {
		return err
	}
	if err := chargeAuthorizedOrganizationAbuseControl(c, org.String(), "credential.mutation", true); err != nil {
		return err
	}
	if err := s.datasourcesService.AttachOrganizationGitLabConnection(c.Context(), org, ds, s.eventActor(c)); err != nil {
		return mapServiceErrorContext(c.Context(), err)
	}
	return c.SendStatus(fiber.StatusNoContent)
}
