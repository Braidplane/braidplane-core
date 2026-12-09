package http

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"

	"github.com/gofiber/fiber/v3"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/projectssvc"
)

type pipelineBackendTemplateReviewer interface {
	SupportsPipelineBackendTemplateReview() bool
	ReviewPipelineBackendTemplate(context.Context, slug.Slug, slug.Slug, model.SetProjectPipelineBackend) (projectssvc.PipelineBackendTemplateReview, error)
}

func (s *server) pipelineBackendTemplateReviewAvailable() bool {
	_, origin := httpsecurity.MCPOAuthAuthority(s.frontendURL)
	reviewer, supported := s.projectsService.(pipelineBackendTemplateReviewer)
	return origin && supported && reviewer.SupportsPipelineBackendTemplateReview() &&
		s.admissionService != nil && s.connectorRegistry.Availability(model.DataSourceTypeGithub, "").Code == connector.Available
}

func projectBackendTemplateReviewParams(body api.ProjectPipelineBackendTemplateReviewRequest) (model.SetProjectPipelineBackend, error) {
	source, err := slug.New(body.DataSourceSlug)
	if err != nil {
		return model.SetProjectPipelineBackend{}, err
	}
	return model.SetProjectPipelineBackend{
		DataSourceSlug: source, Mode: model.SetProjectPipelineBackendModeCreateFromTemplate,
		ProviderOwner: strings.TrimSpace(body.ProviderOwner), RepositoryName: strings.TrimSpace(body.RepositoryName),
		TrackedBranch: strings.TrimSpace(body.TrackedBranch), PipelineDir: body.PipelineDir,
	}, nil
}

func projectBackendTemplateReviewChecks(project, source slug.Slug) []MCPAdditionalCheck {
	projectTarget := model.AuthorizationTarget{Kind: "projects", ProjectSlug: project, Slug: project}
	return []MCPAdditionalCheck{
		{Action: model.Read, Resource: model.ResourceProjects, Target: projectTarget},
		{Action: model.Read, Resource: model.ResourceDataSources, Target: model.AuthorizationTarget{Kind: "datasources", Slug: source}},
		{Action: model.Update, Resource: model.ResourcePipelines, Target: projectTarget, SkipWriteAdmission: true},
	}
}

func (s *server) PrepareProjectPipelineBackendTemplateReview(c fiber.Ctx, orgParam api.SlugParam, projectParam api.ProjectSlugParam) error {
	c.Set(fiber.HeaderCacheControl, "no-store")
	org, project, err := parseProjectPath(orgParam, projectParam)
	if err != nil {
		return err
	}
	target := model.AuthorizationTarget{Kind: "projects", ProjectSlug: project, Slug: project}
	if err := s.authorizeOrgTarget(c, org, model.Update, model.ResourceProjects, target, false); err != nil {
		return err
	}
	var body api.ProjectPipelineBackendTemplateReviewRequest
	if err := c.Bind().Body(&body); err != nil {
		return apierror.InvalidRequestBody()
	}
	params, err := projectBackendTemplateReviewParams(body)
	if err != nil {
		return apierror.ValidationFailed("Invalid data source slug")
	}
	for _, check := range projectBackendTemplateReviewChecks(project, params.DataSourceSlug) {
		if err := s.authorizeOrgTarget(c, org, check.Action, check.Resource, check.Target, false); err != nil {
			return err
		}
	}
	review, err := s.projectBackendTemplateReview(c.Context(), org, project, params)
	if err != nil {
		return mapServiceErrorContext(c.Context(), err)
	}
	return c.JSON(review)
}

func (s *server) projectBackendTemplateReview(ctx context.Context, org, project slug.Slug, params model.SetProjectPipelineBackend) (api.ProjectPipelineBackendTemplateReview, error) {
	if !s.pipelineBackendTemplateReviewAvailable() {
		return api.ProjectPipelineBackendTemplateReview{}, xerror.ExecutionUnavailable().WithPublicDetail("The first-party repository template review is unavailable.")
	}
	review, err := s.projectsService.(pipelineBackendTemplateReviewer).ReviewPipelineBackendTemplate(ctx, org, project, params)
	if err != nil {
		return api.ProjectPipelineBackendTemplateReview{}, err
	}
	authority, _ := httpsecurity.MCPOAuthAuthority(s.frontendURL)
	query := url.Values{
		"data_source_slug": {params.DataSourceSlug.String()}, "provider_owner": {params.ProviderOwner},
		"repository_name": {params.RepositoryName}, "tracked_branch": {params.TrackedBranch},
		"pipeline_dir": {review.PipelineDir}, "review": {review.Digest},
	}
	return api.ProjectPipelineBackendTemplateReview{
		ReviewUrl:    fmt.Sprintf("https://%s/orgs/%s/projects/%s/pipeline-backend/template-review?%s", authority, org, project, query.Encode()),
		ReviewDigest: review.Digest, ReplacesBackend: review.ReplacesBackend,
	}, nil
}

func (s *server) prepareMCPPipelineBackendTemplateReview(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[api.ProjectPipelineBackendTemplateReviewRequest, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	params, err := projectBackendTemplateReviewParams(args.Body)
	if err != nil {
		return MCPInvocation{}, err
	}
	project := args.Path.Project
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceProjects,
		Target: model.AuthorizationTarget{Kind: "projects", ProjectSlug: project, Slug: project}, skipWriteAdmission: true,
		AdditionalChecks: projectBackendTemplateReviewChecks(project, params.DataSourceSlug),
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.projectBackendTemplateReview(ctx, org, project, params)
		},
	}, nil
}
