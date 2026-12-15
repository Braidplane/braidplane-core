package frontend

import (
	"strings"
	"time"

	"github.com/gofiber/fiber/v3"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
	"github.com/Braidplane/braidplane-core/frontend/views"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

func (r *Router) handleWorkflowUse(c fiber.Ctx) error {
	org, project, pipeline, env := c.Params("slug"), c.Params("projectSlug"), c.Params("pipelineSlug"), c.FormValue("environment")
	for _, name := range []string{org, project, pipeline, env} {
		if _, err := slug.New(name); err != nil {
			return c.SendStatus(fiber.StatusBadRequest)
		}
	}
	purpose, readers, expiry := c.FormValue("purpose"), c.FormValue("readers"), c.FormValue("expires")
	operator := c.FormValue("operator")
	trigger := c.FormValue("trigger")
	decision, token := c.FormValue("decision"), c.FormValue("token")
	render := func(review *api.WorkflowUseReview, message string) error {
		return renderTempl(c, views.WorkflowUse(c.Path(), env, r.resolvePagePermissions(c, org).Can("pipelines", "update"), review, purpose, readers, expiry, trigger, operator, message))
	}
	if decision == "edit" {
		return render(nil, "")
	}
	input := api.WorkflowUseRequest{Environment: env, Decision: api.WorkflowUseRequestDecision(decision), ReviewToken: &token}
	if decision != "review_withdrawal" && decision != "withdraw" {
		at, err := time.Parse(time.DateOnly, expiry)
		if err != nil {
			return render(nil, "Choose a future expiry date.")
		}
		if operator != "" {
			input.DestinationOperator = &operator
		}
		if trigger != "" {
			input.Trigger = &trigger
		}
		recipients := strings.Fields(readers)
		input.Purpose, input.Readers, input.ExpiresAt = &purpose, &recipients, &at
	}
	response, err := r.apiClient.DecideWorkflowUseWithResponse(c.Context(), org, project, pipeline, input, frontendRequestEditor(c.Context(), c.Get(fiber.HeaderCookie)))
	if err != nil {
		return render(nil, "The approval service is unavailable. Try again.")
	}
	if response.StatusCode() == fiber.StatusUnauthorized {
		return redirectToLogin(c, c.OriginalURL())
	}
	if response.JSON200 == nil {
		return render(nil, "Could not confirm this use. Check permissions, the deployed workflow and the recipients, then review again.")
	}
	return render(response.JSON200, "")
}
