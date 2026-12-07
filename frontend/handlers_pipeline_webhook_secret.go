package frontend

import (
	"net/http"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
	"github.com/Braidplane/braidplane-core/frontend/views"
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/gofiber/fiber/v3"
)

const pipelineWebhookRotationRoute = "/orgs/:slug/projects/:projectSlug/environments/:environmentSlug/pipeline-triggers/:triggerSlug/webhook-secret/rotate"

func (r *Router) handlePipelineWebhookSecretRotation(c fiber.Ctx) error {
	protectFirstPartyForm(c)
	org, project, ok := projectActionSlugs(c)
	environment, environmentErr := slug.New(c.Params("environmentSlug"))
	trigger, triggerErr := slug.New(c.Params("triggerSlug"))
	if !ok || environmentErr != nil || triggerErr != nil {
		return c.SendStatus(http.StatusBadRequest)
	}

	editor := frontendRequestEditor(c.Context(), c.Get(fiber.HeaderCookie))
	href := c.Path()
	target := org.String() + " / " + project.String() + " / " + environment.String() + " / " + trigger.String()
	if c.Method() == http.MethodPost {
		tag := c.FormValue("rotation_etag")
		if tag == "" {
			return c.SendStatus(http.StatusBadRequest)
		}
		response, err := r.apiClient.RotatePipelineWebhookSecretWithResponse(c.Context(), org.String(), project.String(), environment.String(), trigger.String(), &api.RotatePipelineWebhookSecretParams{IfMatch: &tag}, editor)
		switch {
		case err != nil:
			return c.SendStatus(http.StatusBadGateway)
		case response.StatusCode() == http.StatusUnauthorized:
			return redirectToLogin(c, href)
		case response.StatusCode() == http.StatusPreconditionFailed:
			c.Status(http.StatusPreconditionFailed)
			return renderTempl(c, views.PipelineWebhookSecretRotationPage(target, href, "", "", "", nil))
		case response.JSON200 == nil:
			return c.SendStatus(response.StatusCode())
		default:
			return renderTempl(c, views.PipelineWebhookSecretRotationPage(target, href, "", "", "", response.JSON200))
		}
	}

	response, err := r.apiClient.PreparePipelineWebhookSecretRotationWithResponse(c.Context(), org.String(), project.String(), environment.String(), trigger.String(), editor)
	switch {
	case err != nil:
		return c.SendStatus(http.StatusBadGateway)
	case response.StatusCode() == http.StatusUnauthorized:
		return redirectToLogin(c, href)
	case response.JSON200 == nil:
		return c.SendStatus(response.StatusCode())
	}
	tag := response.HTTPResponse.Header.Get(fiber.HeaderETag)
	if tag == "" {
		return c.SendStatus(http.StatusBadGateway)
	}
	return renderTempl(c, views.PipelineWebhookSecretRotationPage(target, href, response.JSON200.PipelineSlug, tag, httpsecurity.CSRFTokenFromContext(c.Context()), nil))
}
