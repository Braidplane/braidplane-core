package http

import (
	"strings"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/gofiber/fiber/v3"
)

func (s *server) StartGoogleWorkspacePickerReview(c fiber.Ctx, orgParam api.SlugParam, sourceParam api.DataSourceSlugParam) error {
	org, source, err := credentialOwnerSlugs(orgParam, sourceParam)
	if err != nil {
		return err
	}
	if err = s.canTarget(c, org, model.Update, model.ResourceDataSources, model.AuthorizationTarget{Kind: "datasources", Slug: source}); err != nil {
		return err
	}
	if _, err = s.datasourcesService.GetGoogleWorkspacePicker(c.Context(), org, source); err != nil {
		return mapServiceError(err)
	}
	install, err := s.credentialsService.StartOAuthInstall(c.Context(), credentialssvc.StartOAuthInstallParams{Owner: dataSourceCredentialOwner(org, source), Actor: s.eventActor(c), Provider: "google_workspace", Picker: true, Intent: credentialssvc.OAuthInstallIntentRotate})
	if err != nil {
		return mapServiceError(err)
	}
	c.Set("Cache-Control", "no-store")
	return c.JSON(providerInstallToHTTP(install))
}

func (s *server) ReviewGoogleWorkspaceAccess(c fiber.Ctx, orgParam api.SlugParam, sourceParam api.DataSourceSlugParam) error {
	c.Set("Cache-Control", "no-store")
	if s.authenticatedSource(c) == "" {
		return apierror.Unauthorized()
	}
	if s.authenticatedSource(c) != authorization.SourceSession {
		return apierror.Forbidden("datasources", "review")
	}
	org, source, err := credentialOwnerSlugs(orgParam, sourceParam)
	if err != nil {
		return err
	}
	var req api.ReviewGoogleWorkspaceAccessJSONRequestBody
	if c.Bind().Body(&req) != nil || !req.Decision.Valid() || len(req.Ticket) > 128 {
		return apierror.InvalidRequestBody()
	}
	action := model.Update
	if strings.HasPrefix(req.Ticket, "create.") {
		action = model.Create
	}
	if err = s.canTarget(c, org, action, model.ResourceDataSources, model.AuthorizationTarget{Kind: "datasources", Slug: source}); err != nil {
		return err
	}
	reviewer, ok := s.credentialsService.(credentialssvc.WorkspaceReviewer)
	if !ok {
		return apierror.InternalServerError()
	}
	ds, err := s.datasourcesService.FindBySlug(c.Context(), org, source)
	if err != nil {
		return mapServiceError(err)
	}
	response := api.WorkspaceAccessReview{ReadOnly: ds.ReadOnly, Revision: ds.ConnectionRevision}
	if strings.HasPrefix(req.Ticket, "picker.") && req.Decision == "accept" {
		picker, err := s.datasourcesService.GetGoogleWorkspacePicker(c.Context(), org, source)
		if err != nil {
			return mapServiceError(err)
		}
		if picker.ExpectedRevision != ds.ConnectionRevision {
			return apierror.ValidationFailed("Source changed. Restart file selection.")
		}
		response.Picker = &api.GoogleWorkspacePicker{ClientId: picker.ClientID, DeveloperKey: picker.DeveloperKey, AppId: picker.AppID, AccountEmail: picker.AccountEmail, ExpectedRevision: picker.ExpectedRevision}
	}
	review, err := reviewer.ReviewWorkspace(c.Context(), credentialssvc.WorkspaceReviewParams{Owner: dataSourceCredentialOwner(org, source), Actor: s.eventActor(c), Ticket: req.Ticket, Decision: string(req.Decision), ReadOnly: ds.ReadOnly, Revision: ds.ConnectionRevision})
	if err != nil {
		return mapServiceError(err)
	}
	response.Purpose = review.Purpose
	response.NoticeVersion = review.NoticeVersion
	response.NoticeUrl = review.NoticeURL
	response.Scopes = review.Scopes
	if review.Install.AuthorizationURL != "" {
		response.AuthorizationUrl = &review.Install.AuthorizationURL
	}
	return c.JSON(response)
}
