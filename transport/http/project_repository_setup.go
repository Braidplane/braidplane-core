package http

import (
	"context"
	"fmt"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
	"github.com/Braidplane/braidplane-core/pkg/ptr"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/gofiber/fiber/v3"
)

func (s *server) GetProjectRepositorySetup(c fiber.Ctx, orgParam api.SlugParam, projectParam api.ProjectSlugParam) error {
	org, project, err := parseProjectPath(orgParam, projectParam)
	if err != nil {
		return err
	}
	if err := s.canOrg(c, org, model.Read, model.ResourceProjects); err != nil {
		return err
	}
	setup, err := s.readProjectRepositorySetup(c.Context(), org, project, "")
	if err != nil {
		return mapServiceError(err)
	}
	if setup == nil {
		return c.SendStatus(fiber.StatusNoContent)
	}
	return c.JSON(setup)
}

func (s *server) CreateProjectRepository(c fiber.Ctx, orgParam api.SlugParam, projectParam api.ProjectSlugParam, params api.CreateProjectRepositoryParams) error {
	org, project, err := parseProjectPath(orgParam, projectParam)
	if err != nil {
		return err
	}
	if err := s.canOrg(c, org, model.Update, model.ResourceOrganizations); err != nil {
		return err
	}
	if err := s.canOrg(c, org, model.Update, model.ResourceProjects); err != nil {
		return err
	}
	if err := s.canOrg(c, org, model.Create, model.ResourceDataSources); err != nil {
		return err
	}
	var req api.CreateProjectRepositoryRequest
	if err := c.Bind().Body(&req); err != nil {
		return apierror.InvalidRequestBody()
	}
	request, err := projectRepositorySetupRequest(req, ptr.Value(params.MoreTime))
	if err != nil {
		return err
	}
	if params.ExpectedSetupSlug != nil {
		if authorization.DelegatedSource(c.Context()) != "" {
			return apierror.UserPrincipalRequired()
		}
		setup, err := slug.New(*params.ExpectedSetupSlug)
		if err != nil {
			return apierror.ValidationFailed("Invalid expected repository setup slug")
		}
		if err := s.canOrgUserSession(c, org, model.Update, model.ResourceOrganizations); err != nil {
			return err
		}
		target := model.AuthorizationTarget{Kind: "project_repository_setups", ProjectSlug: project, Slug: setup}
		if err := s.authorizeOrgTargetFor(c, org, model.Update, model.ResourceProjects, target, false, "setup"); err != nil {
			return err
		}
		request.ExpectedSetupSlug = setup
	}
	if err := chargeAuthorizedOrganizationAbuseControl(c, org.String(), "pipeline.reconcile", false); err != nil {
		return err
	}
	if authorization.DelegatedSource(c.Context()) != "" {
		result, err := s.prepareProjectRepositorySetup(c.Context(), org, project, request, s.eventActor(c))
		if err != nil {
			return mapServiceErrorContext(c.Context(), err)
		}
		return c.JSON(result)
	}
	setup, err := s.repositorySetupService.Create(c.Context(), org, project, request, s.eventActor(c))
	if err != nil {
		return mapServiceErrorContext(c.Context(), err)
	}
	return c.JSON(projectRepositorySetupToHTTP(setup))
}

func projectRepositorySetupRequest(req api.CreateProjectRepositoryRequest, moreTime bool) (model.CreateProjectRepository, error) {
	provider, err := model.DataSourceTypeString(string(req.Provider))
	if err != nil {
		return model.CreateProjectRepository{}, apierror.ValidationFailed("Invalid repository provider")
	}
	return model.CreateProjectRepository{
		Provider: provider, Owner: req.Owner, RepositoryName: req.RepositoryName,
		TrackedBranch: stringValue(req.TrackedBranch), PipelineDir: stringValue(req.PipelineDir),
		CreatePrivateRepository: bool(req.CreatePrivateRepository), MoreTime: moreTime,
	}, nil
}

type projectRepositorySetupPreparation interface {
	Prepare(context.Context, slug.Slug, slug.Slug, model.CreateProjectRepository, model.EventActor) (*model.ProjectRepositorySetup, error)
}

func (s *server) repositorySetupReviewAuthority() (string, bool) {
	authority, ok := httpsecurity.MCPOAuthAuthority(s.frontendURL)
	_, supported := s.repositorySetupService.(projectRepositorySetupPreparation)
	github := s.githubAppService.RepositorySetupAvailable() &&
		s.connectorRegistry.Availability(model.DataSourceTypeGithub, "").Code == connector.Available
	gitlab := s.connectorRegistry.Availability(model.DataSourceTypeGitlab, "").Code == connector.Available
	return authority, ok && supported && s.admissionService != nil && (github || gitlab)
}

func (s *server) prepareProjectRepositorySetup(ctx context.Context, org, project slug.Slug, req model.CreateProjectRepository, actor model.EventActor) (api.ProjectRepositorySetup, error) {
	authority, ok := s.repositorySetupReviewAuthority()
	if !ok || req.Provider == model.DataSourceTypeGithub && !s.githubAppService.RepositorySetupAvailable() {
		return api.ProjectRepositorySetup{}, connector.ErrConnectorUnavailable
	}
	if err := s.connectorRegistry.Require(req.Provider, ""); err != nil {
		return api.ProjectRepositorySetup{}, err
	}
	setup, err := s.repositorySetupService.(projectRepositorySetupPreparation).Prepare(ctx, org, project, req, actor)
	if err != nil {
		return api.ProjectRepositorySetup{}, err
	}
	status := projectRepositorySetupStatus(ctx, setup)
	if setup.Status != model.ProjectRepositorySetupStatusAttached {
		status.ReviewUrl = ptr.Ptr(fmt.Sprintf("https://%s/organizations/%s/projects/%s?section=repository&repository_path=create&repository_review=%s", authority, org, project, setup.Slug))
	}
	return status, nil
}

type projectGitLabRepositoryProvisioner interface {
	ProvisionGitLab(context.Context, slug.Slug, slug.Slug, slug.Slug, model.EventActor, authorization.Input) (*model.ProjectRepositorySetup, error)
}

func (s *server) projectGitLabRepositoryProvisioningAvailable() bool {
	_, supported := s.repositorySetupService.(projectGitLabRepositoryProvisioner)
	return supported && s.admissionService != nil && s.mcpGitLabRepositoryDiscoveryAvailable() &&
		s.connectorRegistry.Availability(model.DataSourceTypeGitlab, "").Code == connector.Available
}

type gitLabRepositorySourceBinder interface {
	BindGitLabSource(context.Context, slug.Slug, slug.Slug, slug.Slug, model.EventActor, authorization.Input, func(context.Context, slug.Slug) error) (*model.ProjectRepositorySetup, error)
}

type gitLabRepositorySetupStage func(context.Context, slug.Slug, slug.Slug, slug.Slug, authorization.Input, model.EventActor) (api.ProjectRepositorySetup, error)

func (s *server) ProvisionProjectGitLabRepositorySetup(c fiber.Ctx, orgParam api.SlugParam, projectParam api.ProjectSlugParam, setupParam api.Slug) error {
	return s.runGitLabRepositorySetupStage(c, orgParam, projectParam, setupParam, s.provisionProjectGitLabRepositorySetup)
}

func (s *server) BindProjectGitLabRepositorySetupSource(c fiber.Ctx, orgParam api.SlugParam, projectParam api.ProjectSlugParam, setupParam api.Slug) error {
	return s.runGitLabRepositorySetupStage(c, orgParam, projectParam, setupParam, s.bindProjectGitLabRepositorySetupSource)
}

func (s *server) runGitLabRepositorySetupStage(c fiber.Ctx, orgParam api.SlugParam, projectParam api.ProjectSlugParam, setupParam api.Slug, execute gitLabRepositorySetupStage) error {
	if len(c.Body()) != 0 {
		return apierror.InvalidRequestBody()
	}
	org, project, err := parseProjectPath(orgParam, projectParam)
	if err != nil {
		return err
	}
	setup, err := slug.New(setupParam)
	if err != nil {
		return apierror.ValidationFailed("Invalid repository setup slug")
	}
	target := routeAuthorizationTarget(c, model.ResourceProjects)
	if err := s.authorizeOrgTarget(c, org, model.Update, model.ResourceProjects, target, true); err != nil {
		return err
	}
	for _, check := range gitLabRepositorySetupStageChecks(project) {
		if err := s.authorizeOrgTargetFor(c, org, check.Action, check.Resource, check.Target, false, check.Purpose); err != nil {
			return err
		}
	}
	if err := chargeAuthorizedOrganizationAbuseControl(c, org.String(), "pipeline.reconcile", false); err != nil {
		return err
	}
	input := s.restRelatedReadAccess(c, org).input
	input.Action, input.Resource, input.Target = model.Update, model.ResourceProjects, target
	result, err := execute(c.Context(), org, project, setup, input, s.eventActor(c))
	if err != nil {
		return mapServiceErrorContext(c.Context(), err)
	}
	return c.JSON(result)
}

func (s *server) provisionProjectGitLabRepositorySetup(ctx context.Context, org, project, setup slug.Slug, input authorization.Input, actor model.EventActor) (api.ProjectRepositorySetup, error) {
	if !s.projectGitLabRepositoryProvisioningAvailable() {
		return api.ProjectRepositorySetup{}, connector.ErrConnectorUnavailable
	}
	result, err := s.repositorySetupService.(projectGitLabRepositoryProvisioner).ProvisionGitLab(ctx, org, project, setup, actor, input)
	if err != nil {
		return api.ProjectRepositorySetup{}, err
	}
	return projectRepositorySetupStatus(ctx, result), nil
}

func (s *server) gitLabRepositorySetupSourceBindingAvailable() bool {
	_, supported := s.repositorySetupService.(gitLabRepositorySourceBinder)
	return supported && s.admissionService != nil &&
		s.connectorRegistry.Availability(model.DataSourceTypeGitlab, "").Code == connector.Available
}

func (s *server) bindProjectGitLabRepositorySetupSource(ctx context.Context, org, project, setup slug.Slug, input authorization.Input, actor model.EventActor) (api.ProjectRepositorySetup, error) {
	if !s.gitLabRepositorySetupSourceBindingAvailable() {
		return api.ProjectRepositorySetup{}, connector.ErrConnectorUnavailable
	}
	result, err := s.repositorySetupService.(gitLabRepositorySourceBinder).BindGitLabSource(ctx, org, project, setup, actor, input, s.admissionService.CheckDataSourceAdmission)
	if err != nil {
		return api.ProjectRepositorySetup{}, err
	}
	return projectRepositorySetupStatus(ctx, result), nil
}

func gitLabRepositorySetupStageChecks(project slug.Slug) []MCPAdditionalCheck {
	return []MCPAdditionalCheck{
		{Action: model.Update, Resource: model.ResourceProjects, Purpose: "project", Target: model.AuthorizationTarget{Kind: "projects", ProjectSlug: project, Slug: project}},
		{Action: model.Update, Resource: model.ResourceOrganizations},
		{Action: model.Create, Resource: model.ResourceDataSources},
	}
}

func (s *server) GetProjectRepositorySetupAttempt(c fiber.Ctx, orgParam api.SlugParam, projectParam api.ProjectSlugParam, setupParam api.Slug) error {
	org, project, err := parseProjectPath(orgParam, projectParam)
	if err != nil {
		return err
	}
	setup, err := slug.New(setupParam)
	if err != nil {
		return apierror.ValidationFailed("Invalid repository setup slug")
	}
	if err := s.canOrg(c, org, model.Read, model.ResourceProjects); err != nil {
		return err
	}
	result, err := s.readProjectRepositorySetup(c.Context(), org, project, setup)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(result)
}

func (s *server) readProjectRepositorySetup(ctx context.Context, org, project, attempt slug.Slug) (*api.ProjectRepositorySetup, error) {
	var setup *model.ProjectRepositorySetup
	var err error
	if attempt == "" {
		setup, err = s.repositorySetupService.Get(ctx, org, project)
	} else {
		setup, err = s.repositorySetupService.GetAttempt(ctx, org, project, attempt)
	}
	if err != nil || setup == nil {
		return nil, err
	}
	return new(projectRepositorySetupStatus(ctx, setup)), nil
}

func (s *server) AbandonProjectRepositorySetup(c fiber.Ctx, orgParam api.SlugParam, projectParam api.ProjectSlugParam) error {
	org, project, err := parseProjectPath(orgParam, projectParam)
	if err != nil {
		return err
	}
	if err := s.canOrg(c, org, model.Update, model.ResourceOrganizations); err != nil {
		return err
	}
	if err := s.canOrg(c, org, model.Update, model.ResourceProjects); err != nil {
		return err
	}
	var req api.AbandonProjectRepositorySetupRequest
	if err := c.Bind().Body(&req); err != nil {
		return apierror.InvalidRequestBody()
	}
	setup, err := slug.New(req.SetupSlug)
	if err != nil {
		return apierror.ValidationFailed("Invalid repository setup slug")
	}
	if authorization.DelegatedSource(c.Context()) != "" {
		target := model.AuthorizationTarget{Kind: "project_repository_setups", Slug: setup, ProjectSlug: project}
		if err := s.authorizeOrgTargetFor(c, org, model.Update, model.ResourceProjects, target, false, "setup"); err != nil {
			return err
		}
	}
	if err := chargeAuthorizedOrganizationAbuseControl(c, org.String(), "pipeline.reconcile", false); err != nil {
		return err
	}
	result, err := s.abandonProjectRepositorySetup(c.Context(), org, project, setup, bool(req.PreserveResources), s.eventActor(c))
	if err != nil {
		return mapServiceErrorContext(c.Context(), err)
	}
	return c.JSON(result)
}

func (s *server) abandonProjectRepositorySetup(ctx context.Context, org, project, setup slug.Slug, preserveResources bool, actor model.EventActor) (api.ProjectRepositorySetup, error) {
	result, err := s.repositorySetupService.Abandon(ctx, org, project, setup, preserveResources, actor)
	if err != nil {
		return api.ProjectRepositorySetup{}, err
	}
	return projectRepositorySetupStatus(ctx, result), nil
}

func (s *server) CompleteProjectRepositoryGitHubAuthorization(c fiber.Ctx, orgParam api.SlugParam, projectParam api.ProjectSlugParam) error {
	org, project, err := parseProjectPath(orgParam, projectParam)
	if err != nil {
		return err
	}
	if _, err := s.canOrgUserPrincipal(c, org, model.Update, model.ResourceOrganizations); err != nil {
		return err
	}
	if err := s.canOrg(c, org, model.Update, model.ResourceProjects); err != nil {
		return err
	}
	if err := s.canOrg(c, org, model.Create, model.ResourceDataSources); err != nil {
		return err
	}
	var req api.ProjectRepositoryGitHubAuthorization
	if err := c.Bind().Body(&req); err != nil {
		return apierror.InvalidRequestBody()
	}
	setup, err := s.repositorySetupService.Get(c.Context(), org, project)
	if err != nil {
		return mapServiceError(err)
	}
	if setup == nil {
		return apierror.ValidationFailed("Start repository setup before authorizing GitHub")
	}
	if err := chargeAuthorizedOrganizationAbuseControl(c, org.String(), "pipeline.reconcile", false); err != nil {
		return err
	}
	completed, err := s.repositorySetupService.CompleteGitHub(c.Context(), org, setup.Slug, s.eventActor(c), model.GitHubRepositoryAuthorization{State: req.State, Code: req.Code, InstallationID: req.InstallationId})
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(projectRepositorySetupToHTTP(completed))
}

func projectRepositorySetupStatus(ctx context.Context, setup *model.ProjectRepositorySetup) api.ProjectRepositorySetup {
	status := projectRepositorySetupToHTTP(setup)
	if authorization.DelegatedSource(ctx) != "" {
		status.AuthorizationUrl = nil
		status.RepositoryUrl = optionalString(dataSourceDisplayURL(setup.RepositoryURL))
	}
	return status
}

func projectRepositorySetupToHTTP(setup *model.ProjectRepositorySetup) api.ProjectRepositorySetup {
	result := api.ProjectRepositorySetup{
		Slug: setup.Slug.String(), ProjectSlug: setup.ProjectSlug.String(), DataSourceSlug: setup.DataSourceSlug.String(),
		Status: api.ProjectRepositorySetupStatus(setup.Status.String()),
		Request: api.CreateProjectRepositoryRequest{
			Provider: api.CreateProjectRepositoryRequestProvider(setup.Request.Provider.String()),
			Owner:    setup.Request.Owner, RepositoryName: setup.Request.RepositoryName,
			TrackedBranch: ptr.Ptr(setup.Request.TrackedBranch), PipelineDir: ptr.Ptr(setup.Request.PipelineDir),
			CreatePrivateRepository: api.CreateProjectRepositoryRequestCreatePrivateRepository(setup.Request.CreatePrivateRepository),
		},
	}
	if setup.AuthorizationURL != "" {
		result.AuthorizationUrl = ptr.Ptr(setup.AuthorizationURL)
	}
	if setup.RepositoryID != "" {
		result.RepositoryId = ptr.Ptr(setup.RepositoryID)
	}
	if setup.RepositoryURL != "" {
		result.RepositoryUrl = ptr.Ptr(setup.RepositoryURL)
	}
	if setup.FirstCommitSHA != "" {
		result.FirstCommitSha = ptr.Ptr(setup.FirstCommitSHA)
	}
	if setup.FailureCode != "" {
		result.FailureCode = ptr.Ptr(setup.FailureCode)
	}
	result.AbandonedAt = setup.AbandonedAt
	return result
}
