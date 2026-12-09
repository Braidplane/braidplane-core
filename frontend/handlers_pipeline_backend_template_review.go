package frontend

import (
	"encoding/hex"
	"net/http"
	"net/url"
	"strings"

	"github.com/gofiber/fiber/v3"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
	"github.com/Braidplane/braidplane-core/frontend/views"
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
)

const pipelineBackendTemplateReviewRoute = "/orgs/:slug/projects/:projectSlug/pipeline-backend/template-review"

func (r *Router) handlePipelineBackendTemplateReview(c fiber.Ctx) error {
	protectFirstPartyForm(c)
	org, project, ok := projectActionSlugs(c)
	digest := c.Query("review")
	hexDigest, valid := strings.CutPrefix(digest, "sha256:")
	if !ok || !valid || len(hexDigest) != 64 {
		return c.SendStatus(http.StatusBadRequest)
	}
	if _, err := hex.DecodeString(hexDigest); err != nil {
		return c.SendStatus(http.StatusBadRequest)
	}
	body := api.ProjectPipelineBackendTemplateReviewRequest{
		DataSourceSlug: c.Query("data_source_slug"), ProviderOwner: c.Query("provider_owner"),
		RepositoryName: c.Query("repository_name"), TrackedBranch: c.Query("tracked_branch"), PipelineDir: c.Query("pipeline_dir"),
	}
	href := c.Path() + "?" + (url.Values{
		"review": {digest}, "data_source_slug": {body.DataSourceSlug}, "provider_owner": {body.ProviderOwner},
		"repository_name": {body.RepositoryName}, "tracked_branch": {body.TrackedBranch}, "pipeline_dir": {body.PipelineDir},
	}).Encode()
	editor := frontendRequestEditor(c.Context(), c.Get(fiber.HeaderCookie))
	page := views.PipelineBackendTemplateReviewData{
		Project: project.String(), Repository: body.ProviderOwner + "/" + body.RepositoryName,
		Source: body.DataSourceSlug, Branch: body.TrackedBranch, Directory: body.PipelineDir, Href: href,
	}
	if c.Method() == http.MethodPost {
		response, err := r.apiClient.SetProjectPipelineBackendWithResponse(c.Context(), org.String(), project.String(), api.SetProjectPipelineBackendJSONRequestBody{
			Mode: api.SetProjectPipelineBackendRequestModeCreateFromTemplate, DataSourceSlug: body.DataSourceSlug,
			ProviderOwner: &body.ProviderOwner, RepositoryName: &body.RepositoryName,
			TrackedBranch: body.TrackedBranch, PipelineDir: body.PipelineDir, TemplateReviewDigest: &digest,
		}, editor)
		if err != nil {
			return c.SendStatus(http.StatusBadGateway)
		}
		switch {
		case response.StatusCode() == http.StatusUnauthorized:
			return redirectToLogin(c, href)
		case response.StatusCode() == http.StatusConflict:
			page.Outcome = "The project or source changed. Request a new repository review."
		case response.JSON200 == nil:
			page.Outcome = "Core could not finish setting up the repository. Check the project and GitHub before retrying."
		default:
			page.Outcome = "The private repository is connected as the project pipeline backend."
		}
		c.Status(response.StatusCode())
		return renderTempl(c, views.PipelineBackendTemplateReview(page))
	}

	response, err := r.apiClient.PrepareProjectPipelineBackendTemplateReviewWithResponse(c.Context(), org.String(), project.String(), body, editor)
	if err != nil {
		return c.SendStatus(http.StatusBadGateway)
	}
	switch {
	case response.StatusCode() == http.StatusUnauthorized:
		return redirectToLogin(c, href)
	case response.JSON200 == nil:
		return c.SendStatus(response.StatusCode())
	case response.JSON200.ReviewDigest != digest:
		c.Status(http.StatusConflict)
		page.Outcome = "The project or source changed. Request a new repository review."
	default:
		page.ReplacesBackend = response.JSON200.ReplacesBackend
		page.CSRF = httpsecurity.CSRFTokenFromContext(c.Context())
	}
	return renderTempl(c, views.PipelineBackendTemplateReview(page))
}
