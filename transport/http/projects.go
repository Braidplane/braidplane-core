package http

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"github.com/gofiber/fiber/v3"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/logging"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/projectssvc"
)

func (s *server) ListProjects(
	c fiber.Ctx,
	slugParam api.SlugParam,
	params api.ListProjectsParams,
) error {
	orgSlug, err := slug.New(slugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid organization slug: %v", err))
	}

	if err := s.canOrg(c, orgSlug, model.Read, model.ResourceProjects); err != nil {
		return err
	}

	response, err := s.listProjects(c.Context(), orgSlug, params)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(response)
}

func (s *server) listProjects(ctx context.Context, org slug.Slug, params api.ListProjectsParams) (api.ProjectListResponse, error) {
	response, err := s.projectsService.ListProjects(ctx, org, toProjectsListRequest(params))
	if err != nil {
		return api.ProjectListResponse{}, err
	}

	apiProjects := make([]api.Project, 0, len(response.Items))
	for _, project := range response.Items {
		apiProjects = append(apiProjects, projectToHTTP(project))
	}

	return api.ProjectListResponse{
		Projects:   apiProjects,
		HasMore:    response.HasMore,
		NextCursor: response.NextCursor,
		PrevCursor: response.PrevCursor,
	}, nil
}

func (s *server) CreateProject(c fiber.Ctx, slugParam api.SlugParam) error {
	orgSlug, err := slug.New(slugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid organization slug: %v", err))
	}

	if err := s.canOrg(c, orgSlug, model.Create, model.ResourceProjects); err != nil {
		return err
	}
	if err := s.admissionService.CheckProjectAdmission(c.Context(), orgSlug); err != nil {
		return mapServiceError(err)
	}

	var req api.NewProject
	if requestBodyHasKey(c.Body(), "pipeline_backend_data_source_slug") {
		return apierror.ValidationFailed(
			"pipeline_backend_data_source_slug is no longer supported; use PUT /pipeline-backend",
		)
	}
	if err := c.Bind().Body(&req); err != nil {
		return apierror.InvalidRequestBody()
	}
	result, err := s.createProject(c.Context(), orgSlug, req)
	if err != nil {
		return err
	}
	return c.Status(fiber.StatusCreated).JSON(result)
}

func (s *server) createProject(ctx context.Context, org slug.Slug, req api.NewProject) (api.Project, error) {
	var projectSlug slug.Slug
	if req.Slug != nil {
		parsedSlug, err := slug.New(*req.Slug)
		if err != nil {
			return api.Project{}, apierror.ValidationFailed(fmt.Sprintf("Invalid project slug: %v", err))
		}
		projectSlug = parsedSlug
	}

	created, err := s.projectsService.CreateProject(
		ctx,
		org,
		model.NewProject{
			Name: req.Name,
			Slug: projectSlug,
		},
		reqctx.AuditActor(ctx),
	)
	if err != nil {
		return api.Project{}, mapServiceErrorContext(ctx, err)
	}

	return projectToHTTP(*created), nil
}

func (s *server) GetProject(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
) error {
	orgSlug, err := slug.New(slugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid organization slug: %v", err))
	}

	projectSlug, err := slug.New(projectSlugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid project slug: %v", err))
	}

	if err := s.canOrg(c, orgSlug, model.Read, model.ResourceProjects); err != nil {
		return err
	}

	project, err := s.getProject(c.Context(), orgSlug, projectSlug)
	if err != nil {
		return mapServiceError(err)
	}

	return c.JSON(project)
}

func (s *server) getProject(ctx context.Context, org, project slug.Slug) (api.Project, error) {
	record, err := s.projectsService.GetProject(ctx, org, project)
	if err != nil {
		return api.Project{}, err
	}
	return projectToHTTP(*record), nil
}

func (s *server) UpdateProject(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
) error {
	orgSlug, err := slug.New(slugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid organization slug: %v", err))
	}

	projectSlug, err := slug.New(projectSlugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid project slug: %v", err))
	}

	if err := s.canOrg(c, orgSlug, model.Update, model.ResourceProjects); err != nil {
		return err
	}

	var req api.UpdateProject
	if requestBodyHasKey(c.Body(), "pipeline_backend_data_source_slug") {
		return apierror.ValidationFailed(
			"pipeline_backend_data_source_slug is no longer supported; use PUT /pipeline-backend",
		)
	}
	if err := c.Bind().Body(&req); err != nil {
		return apierror.InvalidRequestBody()
	}

	project, err := s.updateProject(c.Context(), orgSlug, projectSlug, req)
	if err != nil {
		return mapServiceError(err)
	}

	return c.JSON(project)
}

func (s *server) updateProject(ctx context.Context, org, project slug.Slug, req api.UpdateProject) (api.Project, error) {
	updated, err := s.projectsService.UpdateProject(ctx, org, project, model.UpdateProject{Name: req.Name}, reqctx.AuditActor(ctx))
	if err != nil {
		return api.Project{}, err
	}
	return projectToHTTP(*updated), nil
}

func (s *server) DeleteProject(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	params api.DeleteProjectParams,
) error {
	orgSlug, projectSlug, err := parseProjectPath(slugParam, projectSlugParam)
	if err != nil {
		return err
	}

	if err := s.canOrg(c, orgSlug, model.Delete, model.ResourceProjects); err != nil {
		return err
	}
	options := model.DeleteProjectOptions{CleanupRemote: params.CleanupRemote != nil && *params.CleanupRemote}
	if options.CleanupRemote {
		if authorization.DelegatedSource(c.Context()) != "" {
			ctx, err := s.authorizeDelegatedProjectGitCleanup(c.Context(), orgSlug, projectSlug)
			if err != nil {
				if xerror.Is(err, projectssvc.ErrDelegatedProjectGitCleanupUnavailable) {
					return mapServiceError(err)
				}
				return err
			}
			c.SetContext(ctx)
		}
		if err := chargeAuthorizedOrganizationAbuseControl(c, orgSlug.String(), "pipeline.git", false); err != nil {
			return err
		}
	}

	if err := s.projectsService.DeleteProject(c.Context(), orgSlug, projectSlug, options, s.eventActor(c)); err != nil {
		return mapServiceError(err)
	}
	return c.SendStatus(fiber.StatusNoContent)
}

// WithProjectGitCleanupExecution enables delegated cleanup with an isolated worker.
func (s *server) WithProjectGitCleanupExecution(configured bool) *Server {
	s.projectGitCleanupConfigured = configured
	return s
}

func (s *server) authorizeDelegatedProjectGitCleanup(ctx context.Context, org, project slug.Slug) (context.Context, error) {
	input := authorization.QueuedActorInput(authorization.Input{
		Operation: authorization.OperationCleanupDeletedProjectRemoteFiles,
		OrgSlug:   &org, Action: model.Delete, Resource: model.ResourceProjects,
		Target: model.AuthorizationTarget{Kind: "projects", ProjectSlug: project, Slug: project},
	}, authorization.DelegatedActor(ctx))
	ctx, err := s.authorizeRequest(ctx, input, false)
	if err != nil {
		return ctx, err
	}
	if !s.projectGitCleanupConfigured {
		return ctx, projectssvc.ErrDelegatedProjectGitCleanupUnavailable
	}
	return ctx, nil
}

func (s *server) SetProjectPipelineBackend(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
) error {
	orgSlug, projectSlug, err := parseProjectPath(slugParam, projectSlugParam)
	if err != nil {
		return err
	}

	delegated := authorization.DelegatedSource(c.Context()) != ""
	if delegated {
		if err := s.canTarget(c, orgSlug, model.Update, model.ResourceProjects, model.AuthorizationTarget{Kind: "projects", Slug: projectSlug}); err != nil {
			return err
		}
	} else if err := s.canOrg(c, orgSlug, model.Update, model.ResourceProjects); err != nil {
		return err
	}

	var req api.SetProjectPipelineBackendRequest
	if err := c.Bind().Body(&req); err != nil {
		return apierror.InvalidRequestBody()
	}

	dataSourceSlug, err := slug.New(req.DataSourceSlug)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid data source slug: %v", err))
	}
	mode, err := model.SetProjectPipelineBackendModeString(string(req.Mode))
	if err != nil {
		slog.LogAttrs(
			c.Context(),
			slog.LevelWarn,
			"invalid project pipeline backend mode",
			slog.String("mode", string(req.Mode)),
			logging.ErrorAttr(err),
		)
		return apierror.ValidationFailed("Invalid pipeline backend mode")
	}
	if mode == model.SetProjectPipelineBackendModeUnknown {
		slog.LogAttrs(
			c.Context(),
			slog.LevelWarn,
			"reserved project pipeline backend mode rejected",
			slog.String("mode", string(req.Mode)),
		)
		return apierror.ValidationFailed("Invalid pipeline backend mode")
	}
	if err := s.canTarget(c, orgSlug, model.Read, model.ResourceDataSources, model.AuthorizationTarget{Kind: "datasources", Slug: dataSourceSlug}); err != nil {
		return err
	}
	if req.TemplateReviewDigest != nil {
		if s.authenticatedSource(c) != authorization.SourceSession {
			return apierror.Forbidden("project pipeline backend", "confirm a repository template from outside a browser session")
		}
		for _, check := range projectBackendTemplateReviewChecks(projectSlug, dataSourceSlug) {
			purpose := ""
			if check.Resource == model.ResourceProjects {
				purpose = "backend_template_review"
			}
			if err := s.authorizeOrgTargetFor(c, orgSlug, check.Action, check.Resource, check.Target, false, purpose); err != nil {
				return err
			}
		}
	}
	if delegated && req.ExpectedProjectUpdatedAt != nil {
		if err := s.canTarget(c, orgSlug, model.Update, model.ResourcePipelines, model.AuthorizationTarget{Kind: "projects", Slug: projectSlug}); err != nil {
			return err
		}
	}
	if err := chargeAuthorizedOrganizationAbuseControl(c, orgSlug.String(), "pipeline.reconcile", false); err != nil {
		return err
	}

	ctx := c.Context()
	if delegated {
		ctx = authorization.WithPipelineInputAuthorization(ctx, s.authorizationService, "setProjectPipelineBackend")
	}
	project, err := s.projectsService.SetProjectPipelineBackend(
		ctx,
		orgSlug,
		projectSlug,
		model.SetProjectPipelineBackend{
			DataSourceSlug:           dataSourceSlug,
			TrackedBranch:            strings.TrimSpace(req.TrackedBranch),
			PipelineDir:              strings.TrimSpace(req.PipelineDir),
			ProviderOwner:            strings.TrimSpace(stringValue(req.ProviderOwner)),
			RepositoryName:           strings.TrimSpace(stringValue(req.RepositoryName)),
			ExpectedRepository:       strings.TrimSpace(stringValue(req.ExpectedRepository)),
			ExpectedProjectUpdatedAt: req.ExpectedProjectUpdatedAt,
			TemplateReviewDigest:     stringValue(req.TemplateReviewDigest),
			Mode:                     mode,
		},
	)
	if err != nil {
		return mapServiceError(err)
	}

	return c.JSON(projectToHTTP(*project))
}

func projectToHTTP(project model.Project) api.Project {
	return api.Project{
		Slug:            project.Slug.String(),
		Name:            project.Name,
		PipelineBackend: projectPipelineBackendToHTTP(project.PipelineBackend),
		CreatedAt:       project.CreatedAt,
		UpdatedAt:       project.UpdatedAt,
	}
}

func projectPipelineBackendToHTTP(
	value *model.ProjectPipelineBackend,
) *api.ProjectPipelineBackend {
	if value == nil {
		return nil
	}

	return &api.ProjectPipelineBackend{
		DataSourceSlug: value.DataSourceSlug.String(),
		Repo:           publicGitRepositoryIdentity(value.Repo),
		TrackedBranch:  value.TrackedBranch,
		PipelineDir:    value.PipelineDir,
		FirstCommitSha: value.FirstCommitSHA,
	}
}

func parseProjectPath(slugParam api.SlugParam, projectSlugParam api.ProjectSlugParam) (slug.Slug, slug.Slug, error) {
	orgSlug, err := slug.New(slugParam)
	if err != nil {
		return "", "", apierror.ValidationFailed(fmt.Sprintf("Invalid organization slug: %v", err))
	}

	projectSlug, err := slug.New(projectSlugParam)
	if err != nil {
		return "", "", apierror.ValidationFailed(fmt.Sprintf("Invalid project slug: %v", err))
	}

	return orgSlug, projectSlug, nil
}
