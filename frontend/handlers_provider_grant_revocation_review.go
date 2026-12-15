package frontend

import (
	"net/http"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
	"github.com/Braidplane/braidplane-core/frontend/views"
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/gofiber/fiber/v3"
)

const providerGrantRevocationReviewRoute = "/orgs/:slug/data-sources/:dsSlug/provider-grant/revoke/review"

func (r *Router) handleProviderGrantRevocationReview(c fiber.Ctx) error {
	protectFirstPartyForm(c)
	org, orgErr := slug.New(c.Params("slug"))
	ds, dsErr := slug.New(c.Params("dsSlug"))
	if orgErr != nil || dsErr != nil {
		return c.SendStatus(http.StatusBadRequest)
	}
	href := c.Path()
	editor := frontendRequestEditor(c.Context(), c.Get(fiber.HeaderCookie))
	if c.Method() == http.MethodGet {
		review, err := r.apiClient.PrepareDataSourceProviderGrantRevocationWithResponse(c.Context(), org.String(), ds.String(), editor)
		switch {
		case err != nil:
			return c.SendStatus(http.StatusBadGateway)
		case review.StatusCode() == http.StatusUnauthorized:
			return redirectToLogin(c, href)
		case review.StatusCode() != http.StatusOK:
			return c.SendStatus(review.StatusCode())
		}
		etag := review.HTTPResponse.Header.Get(fiber.HeaderETag)
		if review.JSON200 == nil || etag == "" {
			return c.SendStatus(http.StatusBadGateway)
		}
		return renderTempl(c, views.ProviderGrantRevocationReview(org.String(), ds.String(), href, httpsecurity.CSRFTokenFromContext(c.Context()), etag, ""))
	}

	etag := c.FormValue("grant_etag")
	if len(etag) != 66 {
		return c.SendStatus(http.StatusBadRequest)
	}
	response, err := r.apiClient.RevokeDataSourceProviderGrantWithResponse(c.Context(), org.String(), ds.String(), &api.RevokeDataSourceProviderGrantParams{IfMatch: &etag}, editor)
	status, message := http.StatusBadGateway, "Revocation could not be confirmed. Check the data source before trying again."
	if err == nil {
		switch response.StatusCode() {
		case http.StatusUnauthorized:
			return redirectToLogin(c, href)
		case http.StatusOK:
			if response.JSON200 != nil {
				status, message = http.StatusOK, "Braidplane access through this provider grant was revoked."
			}
			if response.JSON200 != nil && response.JSON200.Oauth != nil && response.JSON200.Oauth.RevocationOutcome != nil {
				oauth := response.JSON200.Oauth
				switch *oauth.RevocationOutcome {
				case "confirmed":
					message = "Disconnected locally. Google confirmed revocation."
				case "already_invalid":
					message = "Disconnected locally. Google reported that the grant was already invalid."
				case "local_only":
					message = "Disconnected locally. Manage app access in your Google Account."
				}
			}
		case http.StatusPreconditionFailed:
			status, message = http.StatusPreconditionFailed, "The grant changed. Review it again before revoking access."
		case http.StatusUnprocessableEntity:
			status = http.StatusUnprocessableEntity
			if response.JSON422 != nil && response.JSON422.Error.Code == "GOOGLE_REVOKE_UNCONFIRMED" {
				message = "Disconnected locally. Google revocation is unconfirmed. Review third-party connections in your Google Account at https://myaccount.google.com/connections."
			}
			if response.JSON422 != nil && response.JSON422.Error.Code == "PROVIDER_REVOKE_UNCONFIRMED" {
				status, message = http.StatusUnprocessableEntity, "Braidplane access is blocked. Remove the app in HubSpot to revoke provider access."
			}
		default:
			status, message = response.StatusCode(), "Revocation could not be confirmed. Check your access and the data source before trying again."
		}
	}
	c.Status(status)
	return renderTempl(c, views.ProviderGrantRevocationReview(org.String(), ds.String(), href, "", "", message))
}
