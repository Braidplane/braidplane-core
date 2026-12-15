package frontend

import (
	"net/http"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
	"github.com/Braidplane/braidplane-core/frontend/views"
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
	"github.com/gofiber/fiber/v3"
)

func (r *Router) handleWorkspaceReview(c fiber.Ctx) error {
	protectFirstPartyForm(c)
	c.Set(fiber.HeaderContentSecurityPolicy, "default-src 'none'; style-src 'self'; img-src data:; form-action 'self' https://accounts.google.com; base-uri 'none'; frame-ancestors 'none'")
	org, source, err := workspaceRouteSlugs(c)
	if err != nil {
		return c.SendStatus(http.StatusBadRequest)
	}
	ticket, decision := c.Query("ticket"), "preview"
	if c.Method() == http.MethodPost {
		ticket, decision = c.FormValue("ticket"), c.FormValue("decision")
		if decision != "accept" && decision != "decline" {
			return c.SendStatus(http.StatusBadRequest)
		}
	}
	resp, err := r.apiClient.ReviewGoogleWorkspaceAccessWithResponse(c.Context(), org.String(), source.String(), api.ReviewGoogleWorkspaceAccessJSONRequestBody{Ticket: ticket, Decision: api.ReviewGoogleWorkspaceAccessJSONBodyDecision(decision)}, frontendRequestEditor(c.Context(), c.Get(fiber.HeaderCookie)))
	if err != nil {
		return c.SendStatus(http.StatusBadGateway)
	}
	if resp.StatusCode() == http.StatusUnauthorized && decision == "preview" {
		return redirectToLogin(c, c.OriginalURL())
	}
	review := resp.JSON200
	outcome := ""
	switch {
	case review == nil:
		c.Status(resp.StatusCode())
		outcome = "This review is unavailable. Sign in as the member who started it and request a new link."
	case decision == "decline":
		outcome = "You declined access. No new permissions were granted."
	case decision == "accept" && review.AuthorizationUrl != nil:
		c.Set(fiber.HeaderContentSecurityPolicy, "default-src 'none'; frame-ancestors 'none'")
		return c.Redirect().Status(http.StatusSeeOther).To(*review.AuthorizationUrl)
	case decision == "accept" && review.Picker != nil:
		if c.Get("X-Workspace-Picker") == "dialog" {
			return c.JSON(review.Picker)
		}
		c.Set(fiber.HeaderContentSecurityPolicy, "base-uri 'none'; frame-ancestors 'none'; form-action 'self'")
	case decision == "accept":
		return c.SendStatus(http.StatusBadGateway)
	}
	return renderTempl(c, views.WorkspaceReviewPage(org.String(), source.String(), ticket, httpsecurity.CSRFTokenFromContext(c.Context()), outcome, review))
}
