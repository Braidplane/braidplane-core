package frontend

import (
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
	form := views.DataUseForm{Purpose: c.FormValue("purpose"), Trigger: c.FormValue("trigger"), Operator: c.FormValue("operator"), Expires: c.FormValue("expires")}
	for _, value := range c.Request().PostArgs().PeekMulti("readers") {
		form.Readers = append(form.Readers, string(value))
	}
	decision, token := c.FormValue("decision"), c.FormValue("token")
	render := func(review *api.WorkflowUseReview, message string) error {
		manage := r.resolvePagePermissions(c, org).Can("pipelines", "update")
		if manage && (decision == "edit" || message != "" && decision != "review_withdrawal" && decision != "withdraw") {
			r.dataUseOptions(c, org, project, pipeline, env, &form)
		}
		return renderTempl(c, views.WorkflowUse(c.Path(), env, manage, review, form, message))
	}
	if decision == "edit" || decision == "cancel" {
		return render(nil, "")
	}
	input := api.WorkflowUseRequest{Environment: env, Decision: api.WorkflowUseRequestDecision(decision), ReviewToken: &token}
	if decision != "review_withdrawal" && decision != "withdraw" {
		if form.Expires != "" {
			at, err := time.Parse(time.DateOnly, form.Expires)
			if err != nil {
				return render(nil, "Choose a future expiry date.")
			}
			input.ExpiresAt = &at
		}
		if form.Operator != "" {
			input.DestinationOperator = &form.Operator
		}
		if form.Trigger != "" {
			input.Trigger = &form.Trigger
		}
		input.Purpose, input.Readers = &form.Purpose, &form.Readers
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

// Fetch choices only when editing, using the session's existing directory permissions.
func (r *Router) dataUseOptions(c fiber.Ctx, org, project, pipeline, env string, form *views.DataUseForm) {
	form.Editing = true
	if form.Purpose == "" {
		form.Purpose = pipeline
	}
	ctx, cookie := c.Context(), c.Get(fiber.HeaderCookie)
	limit := api.LimitParam(100)
	members, _, _, _ := r.listMembersViaAPI(ctx, cookie, org, &api.ListMembersParams{Limit: &limit})
	keys, _, _, _ := r.listAPIKeysViaAPI(ctx, cookie, org, &api.ListAPIKeysParams{Limit: &limit})
	triggers, _, _, _ := r.listPipelineTriggersViaAPI(ctx, cookie, org, project, env, &api.ListPipelineTriggersParams{Limit: &limit, PipelineSlug: &pipeline})
	form.Incomplete = members == nil || keys == nil || triggers == nil || members.HasMore || keys.HasMore || triggers.HasMore
	if members != nil {
		for _, m := range members.Members {
			form.Choices = append(form.Choices, "member/"+m.UserSlug)
		}
	}
	if keys != nil {
		for _, k := range keys.ApiKeys {
			if k.RevokedAt == nil {
				form.Choices = append(form.Choices, "api-key/"+k.Slug)
			}
		}
	}
	if triggers != nil {
		for _, t := range triggers.PipelineTriggers {
			if t.PipelineSlug == pipeline && t.Enabled && t.Schedule != nil && t.Schedule.Timezone == "UTC" && t.VersionPolicy.Mode == "latest_deployed" && len(t.RuntimeInputKeys) == 0 {
				form.Schedules = append(form.Schedules, t.Slug)
			}
		}
	}
}
