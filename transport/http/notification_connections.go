package http

import (
	"context"
	"net/http"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/gofiber/fiber/v3"
)

func (s *server) ListNotificationConnections(c fiber.Ctx, rawOrg api.SlugParam) error {
	org, err := slug.New(rawOrg)
	if err != nil {
		return apierror.ValidationFailed("Invalid organization slug")
	}
	if err := s.canOrg(c, org, model.Read, model.ResourceAlertDestinations); err != nil {
		return err
	}
	result, err := s.listNotificationConnections(c.Context(), org)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(result)
}

func (s *server) listNotificationConnections(ctx context.Context, org slug.Slug) ([]api.NotificationConnection, error) {
	connections, err := s.credentialsService.ListNotificationConnections(ctx, org)
	if err != nil {
		return nil, err
	}
	result := make([]api.NotificationConnection, 0, len(connections))
	for _, connection := range connections {
		result = append(result, notificationConnectionToHTTP(connection))
	}
	return result, nil
}

func (s *server) CreateNotificationConnection(c fiber.Ctx, rawOrg api.SlugParam) error {
	org, err := slug.New(rawOrg)
	if err != nil {
		return apierror.ValidationFailed("Invalid organization slug")
	}
	if err := s.canOrg(c, org, model.Create, model.ResourceAlertDestinations); err != nil {
		return err
	}
	if err := chargeAuthorizedOrganizationAbuseControl(c, org.String(), "credential.mutation", true); err != nil {
		return err
	}
	var req api.NewNotificationConnection
	if err := c.Bind().Body(&req); err != nil {
		return apierror.InvalidRequestBody()
	}
	connection, err := s.createNotificationConnection(c.Context(), org, s.eventActor(c), req)
	if err != nil {
		return err
	}
	return c.Status(http.StatusCreated).JSON(connection)
}

func (s *server) createNotificationConnection(ctx context.Context, org slug.Slug, actor model.EventActor, req api.NewNotificationConnection) (api.NotificationConnection, error) {
	if !req.Provider.Valid() {
		return api.NotificationConnection{}, apierror.ValidationFailed("A supported notification provider is required")
	}
	var connectionSlug slug.Slug
	if req.Slug != nil {
		var err error
		connectionSlug, err = slug.New(*req.Slug)
		if err != nil {
			return api.NotificationConnection{}, apierror.ValidationFailed("Invalid connection slug")
		}
	}
	connection, err := s.credentialsService.CreateNotificationConnection(ctx, credentialssvc.CreateNotificationConnectionParams{
		Actor: actor, OrgSlug: org, Slug: connectionSlug, Name: req.Name, Provider: string(req.Provider),
	})
	if err != nil {
		return api.NotificationConnection{}, mapServiceErrorContext(ctx, err)
	}
	return notificationConnectionToHTTP(connection), nil
}

func notificationConnectionToHTTP(connection credentialssvc.NotificationConnection) api.NotificationConnection {
	var metadata api.NotificationConnectionMetadata
	// Only provider-owned, explicitly safe fields cross the HTTP boundary.
	_ = metadata.FromSlackNotificationConnectionMetadata(api.SlackNotificationConnectionMetadata{
		WorkspaceId: connection.Account.ID, WorkspaceName: connection.Account.Name,
		ChannelId: connection.Account.ChannelID, ChannelName: connection.Account.ChannelName,
	})
	return api.NotificationConnection{
		Slug: connection.Slug.String(), Name: connection.Name, Provider: api.NotificationProvider(connection.Provider),
		Status: api.CredentialStatus(connection.Status.String()), Metadata: metadata, UpdatedAt: connection.UpdatedAt,
	}
}

func (s *server) ConnectNotificationConnection(c fiber.Ctx, rawOrg api.SlugParam, rawConnection string) error {
	owner, err := s.notificationConnectionOwner(c, rawOrg, rawConnection)
	if err != nil {
		return err
	}
	install, err := s.credentialsService.ConnectNotificationConnection(c.Context(), owner, s.eventActor(c))
	if err != nil {
		return mapServiceError(err)
	}
	return c.Status(http.StatusCreated).JSON(providerInstallToHTTP(install))
}

func (s *server) DisconnectNotificationConnection(c fiber.Ctx, rawOrg api.SlugParam, rawConnection string) error {
	owner, err := s.notificationConnectionOwner(c, rawOrg, rawConnection)
	if err != nil {
		return err
	}
	metadata, err := s.disconnectNotificationConnection(c.Context(), owner.OrgSlug, owner.NotificationConnectionSlug, s.eventActor(c))
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(metadata)
}

func (s *server) disconnectNotificationConnection(ctx context.Context, org, connection slug.Slug, actor model.EventActor) (api.CredentialMetadata, error) {
	owner := credentialssvc.CredentialOwner{Kind: credentialssvc.CredentialOwnerKindNotificationConnection, OrgSlug: org, NotificationConnectionSlug: connection}
	metadata, err := s.credentialsService.Revoke(ctx, credentialssvc.RevokeParams{Owner: owner, Actor: actor})
	if err != nil {
		return api.CredentialMetadata{}, err
	}
	if authorization.DelegatedSource(ctx) != "" {
		metadata.OAuth.FailureCode = ""
		metadata.OAuth.FailureMessage = ""
	}
	return credentialMetadataToHTTP(metadata), nil
}

func (s *server) notificationConnectionOwner(c fiber.Ctx, rawOrg, rawConnection string) (credentialssvc.CredentialOwner, error) {
	org, err := slug.New(rawOrg)
	if err != nil {
		return credentialssvc.CredentialOwner{}, apierror.ValidationFailed("Invalid organization slug")
	}
	if err := s.canOrg(c, org, model.Update, model.ResourceAlertDestinations); err != nil {
		return credentialssvc.CredentialOwner{}, err
	}
	connection, err := slug.New(rawConnection)
	if err != nil {
		return credentialssvc.CredentialOwner{}, apierror.ValidationFailed("Invalid connection slug")
	}
	if err := chargeAuthorizedOrganizationAbuseControl(c, org.String(), "credential.mutation", true); err != nil {
		return credentialssvc.CredentialOwner{}, err
	}
	return credentialssvc.CredentialOwner{Kind: credentialssvc.CredentialOwnerKindNotificationConnection, OrgSlug: org, NotificationConnectionSlug: connection}, nil
}
