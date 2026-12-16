package frontend

import (
	"github.com/gofiber/fiber/v3"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
	"github.com/Braidplane/braidplane-core/frontend/views"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

func (r *Router) handleWorkflowUse(c fiber.Ctx) error {
	org, err := slug.New(c.Params("slug"))
	if err != nil {
		return fiber.ErrBadRequest
	}
	action := c.FormValue("action")
	fingerprint := c.FormValue("fingerprint")
	req := api.WorkflowUseRequest{Action: api.WorkflowUseRequestAction(action), Fingerprint: &fingerprint}
	ctx := c.Context()
	auth := frontendRequestEditor(ctx, c.Get(fiber.HeaderCookie))
	var review *api.WorkflowUseReview
	env := c.FormValue("environment")
	if c.Params("querySlug") != "" {
		source, sourceErr := slug.New(c.Params("dsSlug"))
		query, queryErr := slug.New(c.Params("querySlug"))
		if sourceErr != nil || queryErr != nil {
			return fiber.ErrBadRequest
		}
		response, err := r.apiClient.DecideQueryWorkflowUseWithResponse(ctx, org.String(), source.String(), query.String(), req, auth)
		if err == nil {
			review = response.JSON200
		}
	} else {
		project, projectErr := requiredProjectSlug(c)
		pipeline, pipelineErr := slug.New(c.Params("pipelineSlug"))
		environment, envErr := slug.New(env)
		if projectErr != nil || pipelineErr != nil || envErr != nil {
			return fiber.ErrBadRequest
		}
		response, err := r.apiClient.DecidePipelineWorkflowUseWithResponse(ctx, org.String(), project, environment.String(), pipeline.String(), req, auth)
		if err == nil {
			review = response.JSON200
		}
	}
	c.Set(fiber.HeaderCacheControl, "no-store")
	return renderTempl(c, views.WorkflowDecision(c.Path(), env, action, review))
}
