package frontend

import (
	"net/http"
	"strings"

	"github.com/gofiber/fiber/v3"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
	"github.com/Braidplane/braidplane-core/frontend/views"
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

// #nosec G101 -- This string contains only a route pattern and parameter names.
const environmentSecretReviewRoute = "/orgs/:slug/environments/:environmentSlug/secrets/:environmentSecretKey/review"

func (r *Router) handleEnvironmentSecretReview(c fiber.Ctx) error {
	protectFirstPartyForm(c)
	org, orgErr := slug.New(c.Params("slug"))
	env, envErr := slug.New(c.Params("environmentSlug"))
	key := c.Params("environmentSecretKey")
	if orgErr != nil || envErr != nil {
		return c.SendStatus(http.StatusBadRequest)
	}
	href, cookie := c.Path(), c.Get(fiber.HeaderCookie)
	if c.Method() == http.MethodPost {
		value := string(c.Request().PostArgs().Peek("value"))
		if value == "" {
			c.Status(http.StatusBadRequest)
			return renderTempl(c, views.EnvironmentSecretReview(org.String(), env.String(), key, href, "", false, "Enter a secret value."))
		}
		payload := api.UpsertEnvironmentSecretJSONRequestBody{
			Value: &value, ProtectedEnvironmentConfirmation: optionalAPIFormSlug(c, "protected_environment_confirmation"),
		}
		if c.Request().PostArgs().Has("description") {
			description := strings.TrimSpace(c.FormValue("description"))
			payload.Description = &description
		}
		status, _, err := r.upsertEnvironmentSecretViaAPI(c.Context(), cookie, org.String(), env.String(), key, payload)
		switch {
		case status == http.StatusUnauthorized:
			return redirectToLogin(c, href)
		case err != nil:
			c.Status(status)
			return renderTempl(c, views.EnvironmentSecretReview(org.String(), env.String(), key, href, "", false, "The secret could not be saved."))
		default:
			return renderTempl(c, views.EnvironmentSecretReview(org.String(), env.String(), key, href, "", false, "Secret saved."))
		}
	}
	response, err := r.apiClient.PrepareEnvironmentSecretWithResponse(c.Context(), org.String(), env.String(), key, frontendRequestEditor(c.Context(), cookie))
	switch {
	case err != nil:
		return c.SendStatus(http.StatusBadGateway)
	case response.StatusCode() == http.StatusUnauthorized:
		return redirectToLogin(c, href)
	case response.JSON200 == nil:
		return c.SendStatus(response.StatusCode())
	}
	return renderTempl(c, views.EnvironmentSecretReview(org.String(), env.String(), key, href, httpsecurity.CSRFTokenFromContext(c.Context()), response.JSON200.Protected, ""))
}
