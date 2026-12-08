package http

import (
	"context"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/ptr"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/proofconfigsvc"
	"github.com/gofiber/fiber/v3"
)

func (s *server) ListProofConfigurations(c fiber.Ctx, orgParam api.SlugParam) error {
	org, err := slug.New(orgParam)
	if err != nil {
		return fiber.ErrBadRequest
	}
	if err := s.canOrg(c, org, model.Read, model.ResourceDataSources); err != nil {
		return err
	}
	if err := s.canOrg(c, org, model.Read, model.ResourcePipelines); err != nil {
		return err
	}
	response, err := s.listProofConfigurations(c.Context(), org)
	if err != nil {
		return mapServiceError(err)
	}
	c.Set("Cache-Control", "no-store")
	return c.JSON(response)
}

func (s *server) listProofConfigurations(ctx context.Context, org slug.Slug) ([]api.DataSourceProofConfiguration, error) {
	configurations, err := s.proofConfigurationService.List(ctx, org)
	if err != nil {
		return nil, err
	}
	response := make([]api.DataSourceProofConfiguration, 0, len(configurations))
	for _, configuration := range configurations {
		response = append(response, proofConfigurationResponse(configuration))
	}
	return response, nil
}

func (s *server) GetDataSourceProofConfiguration(c fiber.Ctx, orgParam api.SlugParam, dsParam api.DataSourceSlugParam) error {
	org, ds, err := s.proofConfigurationScope(c, orgParam, dsParam, model.Read)
	if err != nil {
		return err
	}
	configuration, err := s.getProofConfiguration(c.Context(), org, ds)
	if err != nil {
		return mapServiceError(err)
	}
	c.Set("Cache-Control", "no-store")
	return c.JSON(configuration)
}

func (s *server) getProofConfiguration(ctx context.Context, org, source slug.Slug) (api.DataSourceProofConfiguration, error) {
	configuration, err := s.proofConfigurationService.Get(ctx, org, source)
	if err != nil {
		return api.DataSourceProofConfiguration{}, err
	}
	return proofConfigurationResponse(*configuration), nil
}

func (s *server) SetDataSourceProofConfiguration(c fiber.Ctx, orgParam api.SlugParam, dsParam api.DataSourceSlugParam) error {
	org, ds, err := s.proofConfigurationScope(c, orgParam, dsParam, model.Update)
	if err != nil {
		return err
	}
	var request api.DataSourceProofSettings
	if err := c.Bind().Body(&request); err != nil {
		return fiber.ErrBadRequest
	}
	settings := proofconfigsvc.Settings{Enabled: request.Enabled, PublishChecks: request.PublishChecks, ExpectedRepositoryID: request.ExpectedRepositoryId}
	settings.Targets, err = proofTargets(request.Targets)
	if err != nil {
		return err
	}
	if authorization.DelegatedSource(c.Context()) != "" {
		if settings.Enabled {
			return apierror.New(fiber.StatusForbidden, "PROOF_ENABLE_REQUIRES_PROVIDER_AUTHORITY",
				"Use the Proof activation endpoint to enable or update assessments with delegated authorization")
		}
		// The REST response includes the same targets and contexts as GET.
		if _, _, err := s.proofConfigurationScope(c, orgParam, dsParam, model.Read); err != nil {
			return err
		}
	}
	configuration, err := s.setProofConfiguration(c.Context(), org, ds, s.eventActor(c), settings)
	if err != nil {
		return mapServiceError(err)
	}
	c.Set("Cache-Control", "no-store")
	return c.JSON(configuration)
}

var errProofActivationUnavailable = proofconfigsvc.ErrActivationUnavailable

// WithGitHubProofActivation enables delegated activation when the App and webhook route are configured.
func (s *server) WithGitHubProofActivation(configured bool) *Server {
	s.githubProofConfigured = configured
	return s
}

// WithGitLabProofActivation enables setup when the GitLab OAuth server is configured.
func (s *server) WithGitLabProofActivation(configured bool) *Server {
	s.gitlabProofConfigured = configured
	return s
}

// WithStandingProofChecksActivation makes check publishing available to retained activation requests.
func (s *server) WithStandingProofChecksActivation(configured bool) *Server {
	s.standingProofChecksConfigured = configured
	return s
}

func (s *server) proofActivationAvailable() bool {
	return (s.githubProofConfigured || s.gitlabProofConfigured) && s.proofConfigurationService != nil && s.admissionService != nil
}

func (s *server) EnableDataSourceProof(c fiber.Ctx, orgParam api.SlugParam, dsParam api.DataSourceSlugParam) error {
	org, err := slug.New(orgParam)
	if err != nil {
		return fiber.ErrBadRequest
	}
	source, err := slug.New(dsParam)
	if err != nil {
		return fiber.ErrBadRequest
	}
	target := model.AuthorizationTarget{Kind: "datasources", Slug: source}
	if err := s.canTarget(c, org, model.Update, model.ResourceDataSources, target); err != nil {
		return err
	}
	var request api.DataSourceProofActivation
	if err := c.Bind().Body(&request); err != nil {
		return apierror.InvalidRequestBody()
	}
	settings, err := proofActivationSettings(request)
	if err != nil {
		return err
	}
	for _, check := range proofActivationChecks(target, settings.Targets) {
		if err := s.canTarget(c, org, check.Action, check.Resource, check.Target); err != nil {
			return err
		}
	}
	result, err := s.enableProofActivation(c.Context(), org, source, settings)
	if xerror.Is(err, errProofActivationUnavailable) {
		return apierror.New(fiber.StatusServiceUnavailable, errProofActivationUnavailable.Code(), errProofActivationUnavailable.Message())
	}
	if err != nil {
		return mapServiceErrorContext(c.Context(), err)
	}
	c.Set("Cache-Control", "no-store")
	return c.JSON(result)
}

func proofTargets(raw []api.ProofAssessmentTarget) ([]proofconfigsvc.Target, error) {
	targets := make([]proofconfigsvc.Target, 0, len(raw))
	for _, target := range raw {
		project, err := slug.New(target.ProjectSlug)
		if err != nil {
			return nil, fiber.ErrBadRequest
		}
		environment, err := slug.New(target.EnvironmentSlug)
		if err != nil {
			return nil, fiber.ErrBadRequest
		}
		targets = append(targets, proofconfigsvc.Target{
			Project: project, Environment: environment, Ref: target.TargetRef, Path: target.PipelinePath,
			CompareDeployed: ptr.Value(target.CompareDeployed),
		})
	}
	return targets, nil
}

func proofActivationSettings(request api.DataSourceProofActivation) (proofconfigsvc.Settings, error) {
	if request.ExpectedRepositoryId == "" || len(request.Targets) < 1 || len(request.Targets) > 100 {
		return proofconfigsvc.Settings{}, fiber.ErrBadRequest
	}
	targets, err := proofTargets(request.Targets)
	return proofconfigsvc.Settings{Enabled: true, PublishChecks: ptr.Value(request.PublishChecks), ExpectedRepositoryID: request.ExpectedRepositoryId, Targets: targets}, err
}

func proofActivationChecks(source model.AuthorizationTarget, targets []proofconfigsvc.Target) []MCPAdditionalCheck {
	checks := []MCPAdditionalCheck{
		{Action: model.Read, Resource: model.ResourceDataSources, Target: source},
		{Action: model.Update, Resource: model.ResourcePipelines},
		{Action: model.Read, Resource: model.ResourcePipelines},
	}
	for _, target := range targets {
		checks = append(checks,
			MCPAdditionalCheck{
				Action: model.Read, Resource: model.ResourceProjects,
				Target: model.AuthorizationTarget{Kind: "projects", Slug: target.Project},
			},
			MCPAdditionalCheck{
				Action: model.Read, Resource: model.ResourceEnvironments,
				Target: model.AuthorizationTarget{Kind: "project_environments", ProjectSlug: target.Project, EnvironmentSlug: target.Environment},
			},
		)
	}
	return checks
}

func (s *server) enableProofActivation(ctx context.Context, org, source slug.Slug, settings proofconfigsvc.Settings) (api.ProofActivationReceipt, error) {
	if !s.proofActivationAvailable() {
		return api.ProofActivationReceipt{}, errProofActivationUnavailable
	}
	providers := proofconfigsvc.ActivationProviders{
		GitHub: s.githubProofConfigured, GitLab: s.gitlabProofConfigured, PublishChecks: s.standingProofChecksConfigured,
	}
	if err := s.proofConfigurationService.EnableRetained(ctx, org, source, reqctx.AuditActor(ctx), settings, providers); err != nil {
		return api.ProofActivationReceipt{}, err
	}
	return api.ProofActivationReceipt{DataSourceSlug: source.String(), Enabled: true, PublishChecks: settings.PublishChecks}, nil
}

func (s *server) setProofConfiguration(ctx context.Context, org, source slug.Slug, actor model.EventActor, settings proofconfigsvc.Settings) (api.DataSourceProofConfiguration, error) {
	configuration, err := s.proofConfigurationService.Set(ctx, org, source, actor, settings)
	if err != nil {
		return api.DataSourceProofConfiguration{}, err
	}
	return proofConfigurationResponse(*configuration), nil
}

func (s *server) proofConfigurationScope(c fiber.Ctx, orgParam, dsParam string, action model.Action) (slug.Slug, slug.Slug, error) {
	org, err := slug.New(orgParam)
	if err != nil {
		return "", "", fiber.ErrBadRequest
	}
	ds, err := slug.New(dsParam)
	if err != nil {
		return "", "", fiber.ErrBadRequest
	}
	if err := s.canOrg(c, org, action, model.ResourceDataSources); err != nil {
		return "", "", err
	}
	if err := s.canOrg(c, org, action, model.ResourcePipelines); err != nil {
		return "", "", err
	}
	return org, ds, nil
}

func proofConfigurationResponse(configuration proofconfigsvc.Configuration) api.DataSourceProofConfiguration {
	source := configuration.Source
	result := api.DataSourceProofConfiguration{DataSourceSlug: source.Slug.String(), Name: source.Name, Provider: source.Provider, RepositoryId: source.RepositoryID, Enabled: source.Enabled, PublishChecks: source.PublishChecks, Status: configuration.Status, Targets: []api.ProofAssessmentTarget{}, AvailableTargets: []api.ProofTargetContext{}}
	result.WebhookSetupRequired = source.Provider == "gitlab" && source.Enabled && !source.WebhookReady
	for _, target := range configuration.Targets {
		result.Targets = append(result.Targets, api.ProofAssessmentTarget{ProjectSlug: target.Project.String(), EnvironmentSlug: target.Environment.String(), TargetRef: target.Ref, PipelinePath: target.Path, CompareDeployed: new(target.CompareDeployed)})
	}
	for _, target := range configuration.Contexts {
		result.AvailableTargets = append(result.AvailableTargets, api.ProofTargetContext{ProjectSlug: target.Project.String(), EnvironmentSlug: target.Environment.String(), TargetRef: target.Ref, PipelineDirectory: target.Directory})
	}
	return result
}
