package frontend

import (
	"net/http"

	"github.com/Braidplane/braidplane-core/frontend/views"
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/gofiber/fiber/v3"
)

const storedConnectionTestReviewRoute = "/orgs/:slug/data-sources/:dsSlug/test-connection/review"

func (r *Router) handleStoredConnectionTestReview(c fiber.Ctx) error {
	protectFirstPartyForm(c)
	org, orgErr := slug.New(c.Params("slug"))
	ds, dsErr := slug.New(c.Params("dsSlug"))
	if orgErr != nil || dsErr != nil {
		return c.SendStatus(http.StatusBadRequest)
	}
	href, cookie := c.Path(), c.Get(fiber.HeaderCookie)
	if c.Method() == http.MethodPost {
		status, _, err := r.testExistingDataSourceConnectionViaAPI(c.Context(), cookie, org.String(), ds.String())
		switch {
		case status == http.StatusUnauthorized:
			return redirectToLogin(c, href)
		case err != nil:
			c.Status(status)
			return renderTempl(c, views.StoredConnectionTestReview(org.String(), ds.String(), href, "", "Connection test failed."))
		default:
			return renderTempl(c, views.StoredConnectionTestReview(org.String(), ds.String(), href, "", "Connection test passed."))
		}
	}
	response, err := r.apiClient.PrepareStoredDataSourceConnectionTestWithResponse(c.Context(), org.String(), ds.String(), frontendRequestEditor(c.Context(), cookie))
	switch {
	case err != nil:
		return c.SendStatus(http.StatusBadGateway)
	case response.StatusCode() == http.StatusUnauthorized:
		return redirectToLogin(c, href)
	case response.JSON200 == nil:
		return c.SendStatus(response.StatusCode())
	}
	return renderTempl(c, views.StoredConnectionTestReview(org.String(), ds.String(), href, httpsecurity.CSRFTokenFromContext(c.Context()), ""))
}
