package frontend

import (
	"encoding/json"
	"net/http"

	"github.com/Braidplane/braidplane-core/frontend/views"
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/gofiber/fiber/v3"
)

const proofObservationReviewRoute = "/orgs/:slug/projects/:projectSlug/environments/:environmentSlug/proof-observation-reviews/:reviewSlug"

func (r *Router) handleProofObservationReview(c fiber.Ctx) error {
	protectFirstPartyForm(c)
	org, project, env, review := c.Params("slug"), c.Params("projectSlug"), c.Params("environmentSlug"), c.Params("reviewSlug")
	for _, part := range []string{org, project, env, review} {
		if _, err := slug.New(part); err != nil {
			return c.SendStatus(http.StatusBadRequest)
		}
	}
	cookie, href := c.Get(fiber.HeaderCookie), c.Path()
	edit := frontendRequestEditor(c.Context(), cookie)
	if c.Method() == http.MethodPost {
		response, err := r.apiClient.ConfirmProofObservationReviewWithResponse(c.Context(), org, project, env, review, edit)
		switch {
		case err != nil:
			return c.SendStatus(http.StatusBadGateway)
		case response.StatusCode() == http.StatusUnauthorized:
			return redirectToLogin(c, href)
		case response.JSON200 == nil:
			c.Status(response.StatusCode())
			return renderTempl(c, views.ProofObservationReview(href, "", "", nil, "This observation could not be confirmed. Prepare a new preview if the review expired or the target changed."))
		default:
			return renderTempl(c, views.ProofObservationReview(href, "", "", nil, "Confirmed observation "+response.JSON200.Slug+". Current state: "+string(response.JSON200.State)+"."))
		}
	}
	response, err := r.apiClient.GetProofObservationReviewWithResponse(c.Context(), org, project, env, review, edit)
	switch {
	case err != nil:
		return c.SendStatus(http.StatusBadGateway)
	case response.StatusCode() == http.StatusUnauthorized:
		return redirectToLogin(c, href)
	case response.JSON200 == nil:
		c.Status(response.StatusCode())
		return renderTempl(c, views.ProofObservationReview(href, "", "", nil, "This review is unavailable. Sign in with the account that prepared it, or prepare a new preview."))
	}
	target, err := json.MarshalIndent(response.JSON200.Target, "", "  ")
	if err != nil {
		return c.SendStatus(http.StatusBadGateway)
	}
	return renderTempl(c, views.ProofObservationReview(href, httpsecurity.CSRFTokenFromContext(c.Context()), string(target), response.JSON200, ""))
}
