package http

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"strings"

	"github.com/gofiber/fiber/v3"
	"go.opentelemetry.io/otel/trace"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/logging"
	pipelinedrift "github.com/Braidplane/braidplane-core/pkg/pipeline/drift"
	pipelineformat "github.com/Braidplane/braidplane-core/pkg/pipeline/format"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelineruntimevars "github.com/Braidplane/braidplane-core/pkg/pipeline/runtime"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	pipelinevalidate "github.com/Braidplane/braidplane-core/pkg/pipeline/validate"
	"github.com/Braidplane/braidplane-core/pkg/ptr"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcerefssvc"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/readinesssvc"
)

// ListPipelines returns persisted pipeline references for an organization.
func (s *server) ListPipelines(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	params api.ListPipelinesParams,
) error {
	orgSlug, projectSlug, parseErr := parseOrgProjectSlugs(slugParam, projectSlugParam)
	if parseErr != nil {
		return parseErr
	}

	if err := s.canOrg(c, orgSlug, model.Read, model.ResourcePipelines); err != nil {
		return err
	}

	response, err := s.listPipelines(c.Context(), orgSlug, projectSlug, reqctx.GetUserSlug(c, s.sessionStore), params)
	if err != nil {
		return err
	}
	return c.JSON(response)
}

func (s *server) listPipelines(ctx context.Context, org, project, user slug.Slug, params api.ListPipelinesParams) (api.PipelineListResponse, error) {
	response, err := s.pipelinesService.List(ctx, org, project, user, toPipelinesListRequest(params))
	if err != nil {
		return api.PipelineListResponse{}, mapServiceErrorContext(ctx, err)
	}
	pipelinesResponse := make([]api.PipelineRef, len(response.Items))
	for i, item := range response.Items {
		apiPipeline, mapErr := toAPIPipelineRef(item)
		if mapErr != nil {
			slog.Error("failed to map pipeline list item", logging.ErrorAttr(mapErr))
			return api.PipelineListResponse{}, apierror.InternalServerError()
		}
		pipelinesResponse[i] = apiPipeline
	}

	return api.PipelineListResponse{
		Pipelines:  pipelinesResponse,
		HasMore:    response.HasMore,
		NextCursor: response.NextCursor,
		PrevCursor: response.PrevCursor,
	}, nil
}

// GetPipeline returns a persisted pipeline definition by slug.
func (s *server) GetPipeline(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	pipelineSlugParam api.PipelineSlugParam,
) error {
	orgSlug, projectSlug, parseErr := parseOrgProjectSlugs(slugParam, projectSlugParam)
	if parseErr != nil {
		return parseErr
	}

	pipelineSlug, err := slug.New(pipelineSlugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid pipeline slug: %v", err))
	}

	if err := s.canOrg(c, orgSlug, model.Read, model.ResourcePipelines); err != nil {
		return err
	}
	response, err := s.getPipeline(c.Context(), orgSlug, projectSlug, pipelineSlug, reqctx.GetUserSlug(c, s.sessionStore))
	if err != nil {
		return err
	}
	return c.JSON(response)
}

func (s *server) getPipeline(ctx context.Context, org, project, identity, user slug.Slug) (api.Pipeline, error) {
	pipeline, err := s.pipelinesService.Get(ctx, org, project, identity, user)
	if err != nil {
		return api.Pipeline{}, mapServiceErrorContext(ctx, err)
	}
	apiPipeline, err := toAPIPipeline(org, pipeline)
	if err != nil {
		slog.Error("failed to map pipeline", logging.ErrorAttr(err))
		return api.Pipeline{}, apierror.InternalServerError()
	}
	if authorization.DelegatedSource(ctx) != "" {
		apiPipeline.HasPendingSpec = new(apiPipeline.Draft != nil)
		redactPipelineDraftDiagnostics(apiPipeline.Draft)
	}

	return apiPipeline, nil
}

// UpdatePipeline queues a Git proposal for an existing materialized pipeline.
func (s *server) UpdatePipeline(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	pipelineSlugParam api.PipelineSlugParam,
) error {
	orgSlug, projectSlug, parseErr := parseOrgProjectSlugs(slugParam, projectSlugParam)
	if parseErr != nil {
		return parseErr
	}

	pipelineSlug, err := slug.New(pipelineSlugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid pipeline slug: %v", err))
	}

	userSlug, err := s.canOrgUserPrincipal(c, orgSlug, model.Update, model.ResourcePipelines)
	if err != nil {
		return err
	}

	var req api.UpdatePipeline
	if requestBodyHasKey(c.Body(), "mode") || requestBodyHasKey(c.Body(), "source_path") {
		return apierror.ValidationFailed("pipeline update does not accept mode or source_path")
	}
	if err := c.Bind().Body(&req); err != nil {
		return apierror.InvalidRequestBody()
	}

	pipeline, err := pipelineFromUpdateBody(c.Body(), pipelineSlug)
	if err != nil {
		return mapServiceError(err)
	}
	if err := chargeAuthorizedOrganizationAbuseControl(c, orgSlug.String(), "pipeline.git", false); err != nil {
		return err
	}

	updated, err := s.pipelinesService.Update(
		c.Context(),
		orgSlug,
		projectSlug,
		pipelineSlug,
		userSlug,
		s.eventActor(c),
		pipeline,
	)
	if err != nil {
		return mapServiceError(err)
	}

	apiPipeline, err := toAPIPipeline(orgSlug, updated)
	if err != nil {
		slog.Error("failed to map updated pipeline", logging.ErrorAttr(err))
		return apierror.InternalServerError()
	}
	if authorization.DelegatedSource(c.Context()) != "" {
		apiPipeline.HasPendingSpec = new(apiPipeline.Draft != nil)
		redactPipelineDraftDiagnostics(apiPipeline.Draft)
	}

	return c.JSON(apiPipeline)
}

// ReconcilePipelines imports Git-authored pipeline specs into canonical DB storage.
func (s *server) ReconcilePipelines(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
) error {
	orgSlug, projectSlug, parseErr := parseOrgProjectSlugs(slugParam, projectSlugParam)
	if parseErr != nil {
		return parseErr
	}

	if err := s.canOrg(c, orgSlug, model.Update, model.ResourcePipelines); err != nil {
		return err
	}
	userSlug := reqctx.GetUserSlug(c, s.sessionStore)

	var req api.PipelineReconcileRequest
	if requestBodyHasKey(c.Body(), "branch") {
		return apierror.ValidationFailed("branch is no longer accepted; routing uses the project pipeline backend tracked branch")
	}
	if err := json.Unmarshal(c.Body(), &req); err != nil {
		return apierror.InvalidRequestBody()
	}

	serviceReq, err := pipelineReconcileRequestToService(req)
	if err != nil {
		return mapServiceError(err)
	}
	if err := chargeAuthorizedOrganizationAbuseControl(c, orgSlug.String(), "pipeline.git", false); err != nil {
		return err
	}

	result, err := s.reconcilePipelineSource(c.Context(), orgSlug, projectSlug, userSlug, s.eventActor(c), serviceReq)
	if err != nil {
		return mapServiceErrorContext(c.Context(), err)
	}
	response := s.reconcilePipelineReport(c.Context(), orgSlug, projectSlug, result,
		func() error { return s.canReadReadiness(c, orgSlug) }, s.readinessOperations(c, orgSlug))
	return c.JSON(response)
}

func (s *server) reconcilePipelineSource(
	ctx context.Context,
	orgSlug, projectSlug, userSlug slug.Slug,
	actor model.EventActor,
	req pipelinesvc.ReconcilePipelinesRequest,
) (*pipelinesvc.ReconcilePipelinesResult, error) {
	ctx = authorization.WithPipelineInputAuthorization(ctx, s.authorizationService, "reconcilePipelines")
	return s.pipelinesService.ReconcilePipelines(ctx, orgSlug, projectSlug, userSlug, actor, req)
}

func (s *server) reconcilePipelineReport(
	ctx context.Context,
	orgSlug, projectSlug slug.Slug,
	result *pipelinesvc.ReconcilePipelinesResult,
	preflight func() error,
	readOperation readinesssvc.OperationReader,
) api.PipelineReconcileResponse {
	response := toAPIPipelineReconcileResponse(result)
	if result == nil || len(result.Specs) == 0 {
		return response
	}
	const unavailable = "Environment readiness could not be evaluated."
	if err := preflight(); err != nil {
		response.ReadinessWarning = ptr.Ptr(unavailable)
		var denied *apierror.Error
		if xerror.As(err, &denied) && denied.Code == apierror.CodeAuthForbidden {
			response.ReadinessWarning = ptr.Ptr("Read access to pipelines, environments and data sources is required to view readiness.")
		}
		return response
	}
	reports, err := readinesssvc.LoadSpecs(ctx, s.environmentsService, s.dataSourceRefsService, readOperation, orgSlug, projectSlug, result.Specs, s.connectorRegistry)
	if err != nil {
		response.ReadinessWarning = ptr.Ptr(unavailable)
		var denied *apierror.Error
		if xerror.As(err, &denied) && denied.Code == apierror.CodeAuthForbidden {
			response.ReadinessWarning = ptr.Ptr("Read access to queries is required to view saved operation readiness.")
		}
		return response
	}
	for i, report := range reports {
		response.Synced[i].Readiness = toAPIReadinessReport(report)
	}
	return response
}

// ValidatePipeline validates a project-scoped pipeline spec and records failed history for write-authorized callers.
func (s *server) ValidatePipeline(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
) error {
	orgSlug, projectSlug, parseErr := parseOrgProjectSlugs(slugParam, projectSlugParam)
	if parseErr != nil {
		return parseErr
	}
	environmentSlug, err := slug.New(environmentSlugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid environment slug: %v", err))
	}

	if err := s.canOrg(c, orgSlug, model.Read, model.ResourcePipelines); err != nil {
		return err
	}
	delegated := authorization.DelegatedSource(c.Context()) != ""
	if !delegated {
		if err := s.canOrg(c, orgSlug, model.Read, model.ResourceDataSources); err != nil {
			return err
		}
	}

	if _, err := s.projectsService.GetProject(c.Context(), orgSlug, projectSlug); err != nil {
		return mapServiceError(err)
	}

	var req api.PipelineValidationRequest
	if err := c.Bind().Body(&req); err != nil {
		return apierror.InvalidRequestBody()
	}

	pipeline, err := pipelineFromCreateBodyPermissive(c.Body())
	if err != nil {
		return mapServiceError(err)
	}
	if !delegated {
		for _, step := range pipeline.Steps {
			hasReference := (step.Input != nil && step.Input.OutputContractRef != nil) ||
				(step.Query != nil && step.Query.OutputContractRef != nil) ||
				(step.Transform != nil && (step.Transform.InputContractRef != nil || step.Transform.OutputContractRef != nil)) ||
				(step.Sink != nil && step.Sink.InputContractRef != nil)
			if step.Transform != nil {
				for _, attachment := range step.Transform.InputContracts {
					hasReference = hasReference || (attachment != nil && attachment.ContractRef != nil)
				}
			}
			if hasReference {
				if err := s.canOrg(c, orgSlug, model.Read, model.ResourceProjects); err != nil {
					return err
				}
				break
			}
		}
	}

	result, _, err := s.validatePipelineCandidate(
		c.Context(), orgSlug, projectSlug, environmentSlug, s.pipelineValidationHistoryPrincipal(c), pipeline,
	)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(toAPIPipelineValidationResponse(result))
}

func (s *server) validatePipelineCandidate(ctx context.Context, org, project, env slug.Slug, principal pipelinesvc.ValidationHistoryPrincipal, pipeline *pipelinespec.Pipeline) (*pipelinesvc.PipelineValidationResult, slug.Slug, error) {
	if authorization.DelegatedSource(ctx) != "" {
		ctx = authorization.WithPipelineInputAuthorization(ctx, s.authorizationService, "validatePipeline")
	}
	result, err := s.pipelinesService.Validate(ctx, org, project, env, principal.UserSlug, pipeline)
	if err != nil {
		return nil, "", err
	}
	var validationSlug slug.Slug
	if pipeline != nil && pipeline.Metadata.Slug != "" && !result.Valid {
		validationSlug = s.recordFailedPipelineValidation(ctx, org, project, env, principal, pipeline, result)
	}
	return result, validationSlug, nil
}

func (s *server) recordFailedPipelineValidation(ctx context.Context, org, project, env slug.Slug, principal pipelinesvc.ValidationHistoryPrincipal, pipeline *pipelinespec.Pipeline, result *pipelinesvc.PipelineValidationResult) slug.Slug {
	input := authorization.Input{
		Operation:      authorization.OperationRecordPipelineValidation,
		Action:         model.Update,
		Resource:       model.ResourcePipelines,
		Target:         model.AuthorizationTarget{Kind: "project_environments", ProjectSlug: project, EnvironmentSlug: env},
		OrgSlug:        &org,
		Source:         principal.Source,
		UserSlug:       principal.UserSlug,
		APIKeySlug:     principal.APIKeySlug,
		APIKeyRoleSlug: principal.APIKeyRoleSlug,
	}
	ctx, allowed, err := s.checkOperation(ctx, input)
	if err != nil {
		slog.LogAttrs(ctx, slog.LevelError, "authorize pipeline validation result recording failed", authorizationErrorAttrs(ctx, err)...)
		return ""
	}
	if !allowed {
		return ""
	}
	record, err := s.pipelinesService.RecordValidationResult(ctx, org, project, env, principal, pipelinesvc.PipelineValidationResultSourceAPI, pipeline, result)
	if err != nil {
		slog.WarnContext(
			ctx,
			"record pipeline validation result failed",
			slog.String("org_slug", org.String()),
			slog.String("project_slug", project.String()),
			slog.String("environment_slug", env.String()),
			slog.String("pipeline_slug", pipeline.Metadata.Slug.String()),
			logging.ErrorAttr(err),
		)
		return ""
	}
	if record == nil {
		return ""
	}
	return record.Slug
}

// pipelineValidationHistoryPrincipal maps the authenticated request actor into the service auth boundary.
func (s *server) pipelineValidationHistoryPrincipal(c fiber.Ctx) pipelinesvc.ValidationHistoryPrincipal {
	if principal, ok := reqctx.GetAPIKeyPrincipal(c); ok {
		return pipelinesvc.ValidationHistoryPrincipal{
			Source:         s.authenticatedSource(c),
			APIKeySlug:     principal.Slug,
			APIKeyOrgSlug:  principal.OrgSlug,
			APIKeyRoleSlug: principal.Role,
		}
	}
	return pipelinesvc.ValidationHistoryPrincipal{Source: s.authenticatedSource(c), UserSlug: reqctx.GetUserSlug(c, s.sessionStore)}
}

// ListPipelineValidationResults returns durable non-run validation history for one runtime target.
func (s *server) ListPipelineValidationResults(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
	params api.ListPipelineValidationResultsParams,
) error {
	orgSlug, projectSlug, environmentSlug, parseErr := parseOrgProjectEnvironmentSlugs(
		slugParam,
		projectSlugParam,
		environmentSlugParam,
	)
	if parseErr != nil {
		return parseErr
	}

	if err := s.canOrg(c, orgSlug, model.Read, model.ResourcePipelines); err != nil {
		return err
	}
	if err := s.canOrg(c, orgSlug, model.Read, model.ResourceDataSources); err != nil {
		return err
	}
	result, err := s.listPipelineValidationHistory(c.Context(), orgSlug, projectSlug, environmentSlug, s.pipelineValidationHistoryPrincipal(c), params)
	if err != nil {
		return err
	}
	return c.JSON(result)
}

func (s *server) listPipelineValidationHistory(ctx context.Context, org, project, env slug.Slug, principal pipelinesvc.ValidationHistoryPrincipal, params api.ListPipelineValidationResultsParams) (api.PipelineValidationResultListResponse, error) {
	if params.Limit != nil && *params.Limit < 0 {
		return api.PipelineValidationResultListResponse{}, apierror.ValidationFailed("limit must be zero or greater")
	}

	filters := pipelinesvc.PipelineValidationResultFilters{}
	if params.PipelineSlug != nil {
		pipelineSlug, err := slug.New(*params.PipelineSlug)
		if err != nil {
			return api.PipelineValidationResultListResponse{}, apierror.ValidationFailed(fmt.Sprintf("Invalid pipeline slug: %v", err))
		}
		filters.PipelineSlug = &pipelineSlug
	}
	listReq := model.ListRequest{Limit: int(ptr.Value(params.Limit))}
	response, err := s.pipelinesService.ListValidationResults(
		ctx,
		org,
		project,
		env,
		principal,
		filters,
		listReq,
	)
	if err != nil {
		return api.PipelineValidationResultListResponse{}, mapServiceErrorContext(ctx, err)
	}

	results := make([]api.PipelineValidationResultRecord, len(response.Items))
	for i, item := range response.Items {
		results[i] = pipelineValidationStatus(ctx, item)
	}
	return api.PipelineValidationResultListResponse{
		ValidationResults: results,
	}, nil
}

// GetPipelineValidationResult returns one durable non-run validation history record.
func (s *server) GetPipelineValidationResult(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
	validationSlugParam api.ValidationSlugParam,
) error {
	orgSlug, projectSlug, environmentSlug, parseErr := parseOrgProjectEnvironmentSlugs(
		slugParam,
		projectSlugParam,
		environmentSlugParam,
	)
	if parseErr != nil {
		return parseErr
	}
	validationSlug, err := slug.New(validationSlugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid validation slug: %v", err))
	}

	if err := s.canOrg(c, orgSlug, model.Read, model.ResourcePipelines); err != nil {
		return err
	}
	if err := s.canOrg(c, orgSlug, model.Read, model.ResourceDataSources); err != nil {
		return err
	}

	response, err := s.getPipelineValidationHistory(c.Context(), orgSlug, projectSlug, environmentSlug, validationSlug, s.pipelineValidationHistoryPrincipal(c))
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(response)
}

func (s *server) getPipelineValidationHistory(ctx context.Context, org, project, env, validation slug.Slug, principal pipelinesvc.ValidationHistoryPrincipal) (api.PipelineValidationResultRecord, error) {
	record, err := s.pipelinesService.GetValidationResult(ctx, org, project, env, principal, validation)
	if err != nil {
		return api.PipelineValidationResultRecord{}, err
	}
	return pipelineValidationStatus(ctx, record), nil
}

// ListDriftImpactReports returns persisted drift and contract impact reports for a project.
func (s *server) ListDriftImpactReports(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	params api.ListDriftImpactReportsParams,
) error {
	orgSlug, projectSlug, parseErr := parseOrgProjectSlugs(slugParam, projectSlugParam)
	if parseErr != nil {
		return parseErr
	}

	selection, err := selectDriftReportPipeline(projectSlug, params.PipelineSlug)
	if err != nil {
		return err
	}
	if err := s.authorizeOrgTargetFor(c, orgSlug, model.Read, model.ResourcePipelines, selection.target, false, selection.purpose); err != nil {
		return err
	}
	if err := s.canOrg(c, orgSlug, model.Read, model.ResourceDataSources); err != nil {
		return err
	}
	response, err := s.listDriftReports(c.Context(), orgSlug, projectSlug, selection.filter, params)
	if err != nil {
		return err
	}
	return c.JSON(response)
}

type driftReportPipelineSelection struct {
	target  model.AuthorizationTarget
	purpose string
	filter  *slug.Slug
}

func selectDriftReportPipeline(project slug.Slug, filter *string) (driftReportPipelineSelection, error) {
	if filter == nil {
		return driftReportPipelineSelection{target: model.AuthorizationTarget{Kind: "projects", ProjectSlug: project, Slug: project}}, nil
	}
	pipeline, err := slug.New(*filter)
	if err != nil {
		return driftReportPipelineSelection{}, apierror.ValidationFailed(fmt.Sprintf("Invalid pipeline slug: %v", err))
	}
	return driftReportPipelineSelection{
		target:  model.AuthorizationTarget{Kind: "pipelines", Slug: pipeline, ProjectSlug: project},
		purpose: "pipeline_filter", filter: &pipeline,
	}, nil
}

func (s *server) listDriftReports(ctx context.Context, org, project slug.Slug, pipelineFilter *slug.Slug, params api.ListDriftImpactReportsParams) (api.DriftImpactReportListResponse, error) {
	if params.Limit != nil && *params.Limit < 0 {
		return api.DriftImpactReportListResponse{}, apierror.ValidationFailed("limit must be zero or greater")
	}
	if params.Limit != nil && *params.Limit > math.MaxInt32 {
		return api.DriftImpactReportListResponse{}, apierror.ValidationFailed("limit must be less than or equal to 2147483647")
	}

	limit := ptr.Value(params.Limit)
	filters := pipelinesvc.DriftImpactReportFilters{
		ProjectSlug:  &project,
		PipelineSlug: pipelineFilter,
		Limit:        int32(limit), // #nosec G115 -- limit is range-checked above before narrowing.
	}
	if params.DataSourceSlug != nil {
		dataSourceSlug, err := slug.New(*params.DataSourceSlug)
		if err != nil {
			return api.DriftImpactReportListResponse{}, apierror.ValidationFailed(fmt.Sprintf("Invalid data source slug: %v", err))
		}
		filters.DataSourceSlug = &dataSourceSlug
	}
	if params.Status != nil {
		status, err := pipelinedrift.ReportStatusString(string(*params.Status))
		if err != nil {
			return api.DriftImpactReportListResponse{}, apierror.ValidationFailed(fmt.Sprintf("Invalid report status: %v", err))
		}
		filters.Status = &status
	}
	if params.Severity != nil {
		severity, err := pipelinedrift.ReportSeverityString(string(*params.Severity))
		if err != nil {
			return api.DriftImpactReportListResponse{}, apierror.ValidationFailed(fmt.Sprintf("Invalid report severity: %v", err))
		}
		filters.Severity = &severity
	}

	reports, err := s.pipelinesService.ListDriftImpactReports(ctx, org, filters)
	if err != nil {
		return api.DriftImpactReportListResponse{}, mapServiceErrorContext(ctx, err)
	}

	return api.DriftImpactReportListResponse{Reports: toAPIDriftImpactReports(ctx, reports)}, nil
}

// GetDriftImpactReport returns one persisted drift or contract impact report for a project.
func (s *server) GetDriftImpactReport(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	reportSlugParam api.Slug,
) error {
	orgSlug, projectSlug, parseErr := parseOrgProjectSlugs(slugParam, projectSlugParam)
	if parseErr != nil {
		return parseErr
	}
	reportSlug, err := slug.New(reportSlugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid report slug: %v", err))
	}

	if err := s.canOrg(c, orgSlug, model.Read, model.ResourcePipelines); err != nil {
		return err
	}
	if err := s.canOrg(c, orgSlug, model.Read, model.ResourceDataSources); err != nil {
		return err
	}

	response, err := s.getDriftReport(c.Context(), orgSlug, projectSlug, reportSlug)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(response)
}

func (s *server) getDriftReport(ctx context.Context, org, project, reportSlug slug.Slug) (api.DriftImpactReport, error) {
	report, err := s.pipelinesService.GetDriftImpactReport(ctx, org, project, reportSlug)
	if err != nil {
		return api.DriftImpactReport{}, err
	}
	return driftImpactReportStatus(ctx, report), nil
}

// FormatPipelineSpec returns a graph-aware canonical JSON representation of a pipeline spec.
func (s *server) FormatPipelineSpec(
	c fiber.Ctx,
	slugParam api.SlugParam,
) error {
	orgSlug, err := slug.New(slugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid organization slug: %v", err))
	}

	if err := s.canOrg(c, orgSlug, model.Read, model.ResourcePipelines); err != nil {
		return err
	}

	var req api.PipelineSpecFormatRequest
	if err := c.Bind().Body(&req); err != nil {
		return apierror.InvalidRequestBody()
	}
	response, err := formatPipelineSpec(c.Context(), req)
	if err != nil {
		return err
	}
	return c.JSON(response)
}

func formatPipelineSpec(ctx context.Context, req api.PipelineSpecFormatRequest) (api.PipelineSpecFormatResponse, error) {
	if !req.Format.Valid() {
		return api.PipelineSpecFormatResponse{}, apierror.ValidationFailed("Invalid pipeline spec format: expected json or yaml")
	}
	formattedData, diagnostics, err := pipelineformat.FormatData(string(req.Format), []byte(req.Data))
	if err != nil {
		return api.PipelineSpecFormatResponse{}, mapServiceErrorContext(ctx, err)
	}
	return api.PipelineSpecFormatResponse{
		Format:      api.PipelineSpecFormatResponseFormat(req.Format),
		Data:        string(formattedData),
		Diagnostics: toAPIPipelineSpecFormatDiagnostics(diagnostics),
	}, nil
}

// GetPipelineDraft returns a persisted draft definition by pipeline slug.
func (s *server) GetPipelineDraft(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	pipelineSlugParam api.PipelineSlugParam,
) error {
	orgSlug, projectSlug, parseErr := parseOrgProjectSlugs(slugParam, projectSlugParam)
	if parseErr != nil {
		return parseErr
	}

	pipelineSlug, err := slug.New(pipelineSlugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid pipeline slug: %v", err))
	}

	userSlug, err := s.canOrgUserPrincipal(c, orgSlug, model.Read, model.ResourcePipelines)
	if err != nil {
		return err
	}

	response, err := s.getPipelineDraft(c.Context(), orgSlug, projectSlug, pipelineSlug, userSlug)
	if err != nil {
		return err
	}
	return c.JSON(response)
}

func (s *server) getPipelineDraft(ctx context.Context, org, project, pipeline, user slug.Slug) (api.PipelineDraftResponse, error) {
	draft, err := s.pipelinesService.GetDraft(ctx, org, project, pipeline, user)
	if err != nil {
		return api.PipelineDraftResponse{}, mapServiceErrorContext(ctx, err)
	}
	apiDraft, err := toAPIPipelineDraft(draft)
	if err != nil {
		slog.Error("failed to map pipeline draft", logging.ErrorAttr(err))
		return api.PipelineDraftResponse{}, apierror.InternalServerError()
	}
	if authorization.DelegatedSource(ctx) != "" {
		redactPipelineDraftDiagnostics(&apiDraft)
	}

	return api.PipelineDraftResponse{Draft: apiDraft}, nil
}

// SavePipelineDraft stores or updates mutable draft content for a pipeline.
func (s *server) SavePipelineDraft(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	pipelineSlugParam api.PipelineSlugParam,
) error {
	orgSlug, projectSlug, parseErr := parseOrgProjectSlugs(slugParam, projectSlugParam)
	if parseErr != nil {
		return parseErr
	}

	pipelineSlug, err := slug.New(pipelineSlugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid pipeline slug: %v", err))
	}

	userSlug, err := s.canOrgUserPrincipal(c, orgSlug, model.Update, model.ResourcePipelines)
	if err != nil {
		return err
	}

	var req api.SavePipelineDraftJSONRequestBody
	if err := c.Bind().Body(&req); err != nil {
		return apierror.InvalidRequestBody()
	}

	draft, err := s.savePipelineDraft(c.Context(), orgSlug, projectSlug, pipelineSlug, userSlug, s.eventActor(c), c.Body(), req.ExpectedSpecHash)
	if err != nil {
		if response, ok := toAPIPipelineDraftConflictResponse(err); ok {
			return c.Status(fiber.StatusConflict).JSON(response)
		}
		return mapServiceError(err)
	}

	apiDraft, err := toAPIPipelineDraft(draft)
	if err != nil {
		slog.Error("failed to map saved pipeline draft", logging.ErrorAttr(err))
		return apierror.InternalServerError()
	}
	if authorization.DelegatedSource(c.Context()) != "" {
		redactPipelineDraftDiagnostics(&apiDraft)
	}

	return c.JSON(api.PipelineDraftResponse{Draft: apiDraft})
}

func (s *server) savePipelineDraft(ctx context.Context, org, project, pipeline, owner slug.Slug, actor model.EventActor, body []byte, expectedSpecHash *string) (*pipelinesvc.PipelineDraftDetail, error) {
	spec, err := pipelineFromUpdateBodyPermissive(body, pipeline)
	if err != nil {
		return nil, err
	}
	return s.pipelinesService.SaveDraft(ctx, org, project, pipeline, owner, actor, spec, expectedSpecHash)
}

// PublishPipelineDraft queues a Git proposal without mutating the canonical materialization.
func (s *server) PublishPipelineDraft(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	pipelineSlugParam api.PipelineSlugParam,
) error {
	orgSlug, projectSlug, parseErr := parseOrgProjectSlugs(slugParam, projectSlugParam)
	if parseErr != nil {
		return parseErr
	}

	pipelineSlug, err := slug.New(pipelineSlugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid pipeline slug: %v", err))
	}

	userSlug, err := s.canOrgUserPrincipal(c, orgSlug, model.Update, model.ResourcePipelines)
	if err != nil {
		return err
	}

	var req api.PublishPipelineDraftJSONRequestBody
	if err := c.Bind().Body(&req); err != nil {
		return apierror.InvalidRequestBody()
	}
	if err := chargeAuthorizedOrganizationAbuseControl(c, orgSlug.String(), "pipeline.git", false); err != nil {
		return err
	}

	published, err := s.pipelinesService.PublishDraft(
		c.Context(),
		orgSlug,
		projectSlug,
		pipelineSlug,
		userSlug,
		s.eventActor(c),
		req.ExpectedSpecHash,
		req.Force != nil && *req.Force,
	)
	if err != nil {
		if response, ok := toAPIPipelineDraftConflictResponse(err); ok {
			return c.Status(fiber.StatusConflict).JSON(response)
		}
		return mapServiceError(err)
	}

	apiPipeline, err := toAPIPipeline(orgSlug, published)
	if err != nil {
		slog.Error("failed to map published pipeline", logging.ErrorAttr(err))
		return apierror.InternalServerError()
	}

	if authorization.DelegatedSource(c.Context()) != "" && apiPipeline.Draft != nil {
		redactPipelineDraftDiagnostics(apiPipeline.Draft)
	}
	return c.JSON(apiPipeline)
}

// RefreshPipelineDraftProposal queues an exact provider proposal state refresh.
func (s *server) RefreshPipelineDraftProposal(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	pipelineSlugParam api.PipelineSlugParam,
) error {
	orgSlug, projectSlug, parseErr := parseOrgProjectSlugs(slugParam, projectSlugParam)
	if parseErr != nil {
		return parseErr
	}
	pipelineSlug, err := slug.New(pipelineSlugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid pipeline slug: %v", err))
	}
	userSlug, err := s.canOrgUserPrincipal(c, orgSlug, model.Update, model.ResourcePipelines)
	if err != nil {
		return err
	}
	if err := chargeAuthorizedOrganizationAbuseControl(c, orgSlug.String(), "pipeline.git", false); err != nil {
		return err
	}
	refreshed, err := s.pipelinesService.RefreshDraftProposal(
		c.Context(), orgSlug, projectSlug, pipelineSlug, userSlug, s.eventActor(c),
	)
	if err != nil {
		return mapServiceError(err)
	}
	apiPipeline, err := toAPIPipeline(orgSlug, refreshed)
	if err != nil {
		return apierror.InternalServerError()
	}
	if authorization.DelegatedSource(c.Context()) != "" {
		redactPipelineDraftDiagnostics(apiPipeline.Draft)
	}
	return c.JSON(apiPipeline)
}

// DeletePipelineDraft removes a persisted draft definition by pipeline slug.
func (s *server) DeletePipelineDraft(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	pipelineSlugParam api.PipelineSlugParam,
) error {
	orgSlug, projectSlug, parseErr := parseOrgProjectSlugs(slugParam, projectSlugParam)
	if parseErr != nil {
		return parseErr
	}

	pipelineSlug, err := slug.New(pipelineSlugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid pipeline slug: %v", err))
	}

	userSlug, err := s.canOrgUserPrincipal(c, orgSlug, model.Update, model.ResourcePipelines)
	if err != nil {
		return err
	}

	if err := s.pipelinesService.DeleteDraft(
		c.Context(),
		orgSlug,
		projectSlug,
		pipelineSlug,
		userSlug,
		s.eventActor(c),
	); err != nil {
		return mapServiceError(err)
	}

	return c.SendStatus(fiber.StatusNoContent)
}

// ListPipelineVersions returns persisted immutable versions for a pipeline.
func (s *server) ListPipelineVersions(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	pipelineSlugParam api.PipelineSlugParam,
	params api.ListPipelineVersionsParams,
) error {
	orgSlug, projectSlug, parseErr := parseOrgProjectSlugs(slugParam, projectSlugParam)
	if parseErr != nil {
		return parseErr
	}

	pipelineSlug, err := slug.New(pipelineSlugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid pipeline slug: %v", err))
	}

	if err := s.canOrg(c, orgSlug, model.Read, model.ResourcePipelines); err != nil {
		return err
	}

	response, err := s.listPipelineVersions(c.Context(), orgSlug, projectSlug, pipelineSlug, params)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(response)
}

func (s *server) listPipelineVersions(ctx context.Context, org, project, pipeline slug.Slug, params api.ListPipelineVersionsParams) (api.PipelineVersionListResponse, error) {
	req := optionalPageRequest(params.Limit, params.Cursor, params.Direction)
	page, err := s.pipelinesService.ListVersions(ctx, org, project, pipeline, req)
	if err != nil {
		return api.PipelineVersionListResponse{}, err
	}
	items := make([]api.PipelineVersionRef, len(page.Items))
	for i, item := range page.Items {
		items[i] = toAPIPipelineVersionRef(item)
	}
	response := api.PipelineVersionListResponse{Versions: items, NextCursor: page.NextCursor, PrevCursor: page.PrevCursor}
	if req != nil {
		response.HasMore = &page.HasMore
	}
	return response, nil
}

// GetPipelineVersion returns one persisted immutable pipeline version snapshot.
func (s *server) GetPipelineVersion(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	pipelineSlugParam api.PipelineSlugParam,
	specHashParam api.PipelineVersionIdParam,
) error {
	orgSlug, projectSlug, parseErr := parseOrgProjectSlugs(slugParam, projectSlugParam)
	if parseErr != nil {
		return parseErr
	}

	pipelineSlug, err := slug.New(pipelineSlugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid pipeline slug: %v", err))
	}

	if err := s.canOrg(c, orgSlug, model.Read, model.ResourcePipelines); err != nil {
		return err
	}

	response, err := s.getPipelineVersion(c.Context(), orgSlug, projectSlug, pipelineSlug, specHashParam)
	if err != nil {
		return err
	}
	c.Set(fiber.HeaderCacheControl, "no-store")
	return c.JSON(response)
}

func (s *server) getPipelineVersion(ctx context.Context, org, project, pipeline slug.Slug, specHash string) (api.PipelineVersion, error) {
	version, err := s.pipelinesService.GetVersion(ctx, org, project, pipeline, specHash)
	if err != nil {
		return api.PipelineVersion{}, mapServiceErrorContext(ctx, err)
	}
	apiVersion, err := toAPIPipelineVersion(version)
	if err != nil {
		slog.Error("failed to map pipeline version", logging.ErrorAttr(err))
		return api.PipelineVersion{}, apierror.InternalServerError()
	}

	apiVersion.CompositionAdmissionEnabled = true
	return apiVersion, nil
}

// ListPipelineDeployments returns deployed pipeline versions for an environment.
func (s *server) ListPipelineDeployments(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
	params api.ListPipelineDeploymentsParams,
) error {
	orgSlug, projectSlug, parseErr := parseOrgProjectSlugs(slugParam, projectSlugParam)
	if parseErr != nil {
		return parseErr
	}
	environmentSlug, err := slug.New(environmentSlugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid environment slug: %v", err))
	}

	if err := s.canOrg(c, orgSlug, model.Read, model.ResourcePipelines); err != nil {
		return err
	}

	response, err := s.listPipelineDeployments(c.Context(), orgSlug, projectSlug, environmentSlug, params)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(response)
}

func (s *server) listPipelineDeployments(ctx context.Context, org, project, environment slug.Slug, params api.ListPipelineDeploymentsParams) (api.PipelineDeploymentListResponse, error) {
	req := optionalPageRequest(params.Limit, params.Cursor, params.Direction)
	page, err := s.pipelinesService.ListDeployments(ctx, org, project, environment, req)
	if err != nil {
		return api.PipelineDeploymentListResponse{}, err
	}
	items := make([]api.PipelineDeployment, len(page.Items))
	for i, item := range page.Items {
		items[i] = toAPIPipelineDeployment(item)
	}
	response := api.PipelineDeploymentListResponse{Deployments: items, NextCursor: page.NextCursor, PrevCursor: page.PrevCursor}
	if req != nil {
		response.HasMore = &page.HasMore
	}
	return response, nil
}

// GetPipelineDeployment returns one environment-scoped deployment pointer.
func (s *server) GetPipelineDeployment(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
	pipelineSlugParam api.PipelineSlugParam,
) error {
	orgSlug, projectSlug, environmentSlug, pipelineSlug, parseErr := parseDeploymentSlugs(
		slugParam,
		projectSlugParam,
		environmentSlugParam,
		pipelineSlugParam,
	)
	if parseErr != nil {
		return parseErr
	}

	if err := s.canOrg(c, orgSlug, model.Read, model.ResourcePipelines); err != nil {
		return err
	}

	response, err := s.getPipelineDeployment(c.Context(), orgSlug, projectSlug, environmentSlug, pipelineSlug)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(response)
}

func (s *server) getPipelineDeployment(ctx context.Context, org, project, environment, pipeline slug.Slug) (api.PipelineDeployment, error) {
	deployment, err := s.pipelinesService.GetDeployment(ctx, org, project, environment, pipeline)
	if err != nil {
		return api.PipelineDeployment{}, err
	}
	return toAPIPipelineDeployment(deployment), nil
}

// ComparePipelineDeployment checks a candidate against the observed deployment revision.
func (s *server) ComparePipelineDeployment(
	c fiber.Ctx,
	orgParam api.SlugParam,
	projectParam api.ProjectSlugParam,
	environmentParam api.EnvironmentSlugParam,
	pipelineParam api.PipelineSlugParam,
) error {
	org, project, environment, pipeline, err := parseDeploymentSlugs(orgParam, projectParam, environmentParam, pipelineParam)
	if err != nil {
		return err
	}
	if err := s.authorizeOrg(c, org, model.Read, model.ResourcePipelines, false); err != nil {
		return err
	}
	if authorization.DelegatedSource(c.Context()) != "" {
		baseline := model.AuthorizationTarget{Kind: "pipelines", Slug: pipeline, ProjectSlug: project}
		if err := s.authorizeOrgTargetFor(c, org, model.Read, model.ResourcePipelines, baseline, false, "authored_baseline"); err != nil {
			return err
		}
	}
	result, err := s.compareDeployment(c.Context(), org, project, environment, pipeline, c.Body())
	if err != nil {
		return mapServiceError(err)
	}
	c.Set(fiber.HeaderCacheControl, "no-store")
	return c.JSON(result)
}

func (s *server) compareDeployment(ctx context.Context, org, project, environment, pipeline slug.Slug, candidate json.RawMessage) (api.PipelineDeploymentComparison, error) {
	result, err := s.pipelinesService.CompareDeployment(ctx, org, project, environment, pipeline, candidate)
	if err != nil {
		return api.PipelineDeploymentComparison{}, err
	}
	findings := make([]api.PipelineComparisonFinding, 0, len(result.Impact.Findings))
	for _, finding := range result.Impact.Findings {
		findings = append(findings, api.PipelineComparisonFinding{
			Severity: api.PipelineComparisonSeverity(finding.Severity.String()),
			Message:  finding.Message,
		})
	}
	return api.PipelineDeploymentComparison{
		OrganizationSlug:   org.String(),
		ProjectSlug:        project.String(),
		EnvironmentSlug:    environment.String(),
		PipelineSlug:       pipeline.String(),
		DeploymentRevision: result.DeploymentRevision,
		DeployedAt:         result.DeployedAt,
		BaselineSpecHash:   result.BaselineSpecHash,
		CandidateSpecHash:  result.CandidateSpecHash,
		Severity:           api.PipelineComparisonSeverity(result.Impact.Severity.String()),
		Findings:           findings,
	}, nil
}

// DeployPipeline points an environment at an immutable pipeline version.
func (s *server) DeployPipeline(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
	pipelineSlugParam api.PipelineSlugParam,
) error {
	orgSlug, projectSlug, environmentSlug, pipelineSlug, parseErr := parseDeploymentSlugs(
		slugParam,
		projectSlugParam,
		environmentSlugParam,
		pipelineSlugParam,
	)
	if parseErr != nil {
		return parseErr
	}

	if err := s.canOrg(c, orgSlug, model.Update, model.ResourcePipelines); err != nil {
		return err
	}

	var req api.DeployPipelineJSONRequestBody
	if err := c.Bind().Body(&req); err != nil {
		return apierror.InvalidRequestBody()
	}

	if authorization.DelegatedSource(c.Context()) != "" {
		if err := s.canOrg(c, orgSlug, model.Read, model.ResourcePipelines); err != nil {
			return err
		}
		authored := model.AuthorizationTarget{Kind: "pipelines", Slug: pipelineSlug, ProjectSlug: projectSlug}
		if err := s.authorizeOrgTargetFor(c, orgSlug, model.Read, model.ResourcePipelines, authored, false, "authored"); err != nil {
			return err
		}
	}
	var previewAccess pipelinesvc.DeploymentPreviewAccess
	if req.PreviewDigest != nil {
		previewAccess = s.deploymentPreviewAccess(c, orgSlug)
	}
	result, err := s.deployPipeline(c.Context(), orgSlug, projectSlug, environmentSlug, pipelineSlug, s.eventActor(c), req, previewAccess)
	if err != nil {
		var invalid *apierror.Error
		if xerror.As(err, &invalid) {
			return invalid
		}
		return mapServiceError(err)
	}
	return c.JSON(result)
}

func (s *server) deployPipeline(ctx context.Context, orgSlug, projectSlug, environmentSlug, pipelineSlug slug.Slug, actor model.EventActor, req api.PipelineDeploymentRequest, previewAccess pipelinesvc.DeploymentPreviewAccess) (api.PipelineDeployment, error) {
	if authorization.DelegatedSource(ctx) != "" {
		if req.PreviewDigest == nil || req.ExpectedRevision == nil || req.SourceEnvironmentSlug != nil {
			return api.PipelineDeployment{}, pipelinesvc.ErrDelegatedDeploymentReviewRequired
		}
		ctx = authorization.WithPipelineInputAuthorization(ctx, s.authorizationService, "deployPipeline")
	}
	var sourceEnvironmentSlug *slug.Slug
	if req.SourceEnvironmentSlug != nil {
		parsedSourceEnvironmentSlug, err := slug.New(*req.SourceEnvironmentSlug)
		if err != nil {
			return api.PipelineDeployment{}, apierror.ValidationFailed(fmt.Sprintf("Invalid source environment slug: %v", err))
		}
		sourceEnvironmentSlug = &parsedSourceEnvironmentSlug
	}
	var confirmation *slug.Slug
	if err := protectedConfirmationFromNullableSlug(req.ProtectedEnvironmentConfirmation, &confirmation); err != nil {
		return api.PipelineDeployment{}, apierror.ValidationFailed(fmt.Sprintf("Invalid protected environment confirmation: %v", err))
	}
	var additionalConfirmations []slug.Slug
	for _, environment := range ptr.Value(req.AdditionalProtectedEnvironmentConfirmations) {
		confirmation, err := slug.New(environment)
		if err != nil {
			return api.PipelineDeployment{}, apierror.ValidationFailed("Invalid additional protected environment confirmation")
		}
		additionalConfirmations = append(additionalConfirmations, confirmation)
	}
	var proofReceiptSlug *slug.Slug
	if req.ProofReceiptSlug != nil {
		parsedProofReceiptSlug, err := slug.New(*req.ProofReceiptSlug)
		if err != nil {
			return api.PipelineDeployment{}, apierror.ValidationFailed(fmt.Sprintf("Invalid proof receipt slug: %v", err))
		}
		proofReceiptSlug = &parsedProofReceiptSlug
	}
	if _, err := s.pipelinesService.GetDeployment(
		ctx,
		orgSlug,
		projectSlug,
		environmentSlug,
		pipelineSlug,
	); xerror.Is(err, pipelinesvc.ErrPipelineDeploymentNotFound) {
		if err := s.admissionService.CheckDeploymentAdmission(ctx, orgSlug); err != nil {
			return api.PipelineDeployment{}, err
		}
	} else if err != nil {
		return api.PipelineDeployment{}, err
	}

	deployment, err := s.pipelinesService.Deploy(
		ctx,
		orgSlug,
		projectSlug,
		environmentSlug,
		pipelineSlug,
		actor,
		pipelinesvc.DeployPipelineRequest{
			ResolutionInputs:                            deploymentResolutionInputs(req.ResolutionInputs),
			RefreshRuntimeInputAuthority:                ptr.Value(req.RefreshRuntimeInputAuthority),
			ResolveCurrentRuntimeInputs:                 ptr.Value(req.ResolveCurrentRuntimeInputs),
			PreviewDigest:                               req.PreviewDigest,
			PreviewAccess:                               previewAccess,
			SpecHash:                                    req.SpecHash,
			ExpectedCurrentSpecHash:                     req.ExpectedCurrentSpecHash,
			ExpectedRevision:                            req.ExpectedRevision,
			CompiledPlanDigest:                          req.CompiledPlanDigest,
			ResolutionDigest:                            req.ResolutionDigest,
			SourceEnvironmentSlug:                       sourceEnvironmentSlug,
			ProtectedEnvironmentConfirmation:            confirmation,
			AdditionalProtectedEnvironmentConfirmations: additionalConfirmations,
			ProofReceiptSlug:                            proofReceiptSlug,
		},
	)
	if err != nil {
		return api.PipelineDeployment{}, err
	}

	return toAPIPipelineDeployment(deployment), nil
}

// ListPipelineRuns returns paginated run metadata for an organization.
func (s *server) ListPipelineRuns(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
	params api.ListPipelineRunsParams,
) error {
	orgSlug, projectSlug, environmentSlug, parseErr := parseOrgProjectEnvironmentSlugs(
		slugParam,
		projectSlugParam,
		environmentSlugParam,
	)
	if parseErr != nil {
		return parseErr
	}

	if err := s.canOrg(c, orgSlug, model.Read, model.ResourcePipelines); err != nil {
		return err
	}
	runs, err := s.listPipelineRuns(c.Context(), orgSlug, projectSlug, environmentSlug, params)
	if err != nil {
		var validation *apierror.Error
		if xerror.As(err, &validation) {
			return err
		}
		return mapServiceError(err)
	}
	return c.JSON(runs)
}

func (s *server) listPipelineRuns(ctx context.Context, org, project, env slug.Slug, params api.ListPipelineRunsParams) (api.PipelineRunListResponse, error) {
	filters := &pipelinesvc.RunFilters{}
	if params.Status != nil {
		status := string(*params.Status)
		filters.Status = &status
	}
	if params.PipelineSlug != nil {
		pipelineSlug, err := slug.New(*params.PipelineSlug)
		if err != nil {
			return api.PipelineRunListResponse{}, apierror.ValidationFailed(fmt.Sprintf("Invalid pipeline slug: %v", err))
		}
		filters.PipelineSlug = &pipelineSlug
	}
	if params.Mode != nil {
		mode := string(*params.Mode)
		switch mode {
		case "full", "incremental", "backfill":
			filters.Mode = &mode
		default:
			return api.PipelineRunListResponse{}, apierror.ValidationFailed("Invalid run mode: must be full, incremental, or backfill")
		}
	}
	if params.BackfillSeriesSlug != nil {
		backfillSeriesSlug, err := slug.New(*params.BackfillSeriesSlug)
		if err != nil {
			return api.PipelineRunListResponse{}, apierror.ValidationFailed(fmt.Sprintf("Invalid backfill series slug: %v", err))
		}
		backfillSeriesSlugString := backfillSeriesSlug.String()
		filters.BackfillSeriesSlug = &backfillSeriesSlugString
	}

	response, err := s.pipelinesService.ListRuns(
		ctx,
		org,
		project,
		env,
		filters,
		toPipelineRunsListRequest(params),
	)
	if err != nil {
		return api.PipelineRunListResponse{}, err
	}

	runs := make([]api.PipelineRunMetadata, len(response.Items))
	for i, item := range response.Items {
		runs[i] = pipelineRunStatus(ctx, item)
	}

	return api.PipelineRunListResponse{
		Runs:       runs,
		HasMore:    response.HasMore,
		NextCursor: response.NextCursor,
		PrevCursor: response.PrevCursor,
	}, nil
}

// GetPipelineRun returns persisted run diagnostics for a run slug.
func (s *server) GetPipelineRun(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
	runSlugParam api.RunSlugParam,
) error {
	orgSlug, projectSlug, environmentSlug, parseErr := parseOrgProjectEnvironmentSlugs(
		slugParam,
		projectSlugParam,
		environmentSlugParam,
	)
	if parseErr != nil {
		return parseErr
	}

	runSlug, err := slug.New(runSlugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid run slug: %v", err))
	}

	if err := s.canOrg(c, orgSlug, model.Read, model.ResourcePipelines); err != nil {
		return err
	}

	response, err := s.getRunDetail(c.Context(), s.restRelatedReadAccess(c, orgSlug), orgSlug, projectSlug, environmentSlug, runSlug)
	if err != nil {
		return err
	}
	return c.JSON(response)
}

func (s *server) getRunDetail(ctx context.Context, access relatedReadAccess, org, project, env, runSlug slug.Slug) (api.PipelineRunRecord, error) {
	run, err := s.pipelinesService.GetRun(ctx, org, project, env, runSlug.String())
	if err != nil {
		return api.PipelineRunRecord{}, mapServiceErrorContext(ctx, err)
	}
	var projection api.PipelineRunRecord
	if authorization.DelegatedSource(ctx) != "" {
		projection = delegatedRunRecord(run, pipelineRunStatus(ctx, &run.Metadata), org)
	} else {
		projection = toAPIPipelineRunRecord(run)
	}
	if run.HasArtifactEvidence {
		evidence, err := s.pipelinesService.GetRunCompletion(ctx, org, project, env, runSlug)
		if err != nil {
			return api.PipelineRunRecord{}, mapServiceErrorContext(ctx, err)
		}
		filtered, err := s.authorizedCompletion(ctx, access, org, project, env, evidence)
		if err != nil {
			return api.PipelineRunRecord{}, err
		}
		projection.ArtifactDelivery = filtered.ArtifactDelivery
		if filtered.Parent != nil && filtered.Parent.ArtifactDelivery != nil {
			projection.ArtifactHandoff = filtered.Parent
		}
		for _, child := range filtered.Children {
			if child.ArtifactDelivery != nil {
				projection.ArtifactHandoff = &child
				break
			}
		}
	}
	if failure := projection.Timeline.Failure; run.Metadata.Source.Type == model.PipelineRunSourceTypeCompletion &&
		failure != nil && failure.ReasonCode != nil && strings.HasPrefix(string(*failure.ReasonCode), "artifact_") {
		failure.DataSourceSlug = nil
		if projection.ArtifactHandoff == nil {
			failure.Error = "The run could not read its required input."
			failure.ReasonCode, failure.ActionHint = nil, nil
			projection.Metadata.ErrorSummary = &failure.Error
		}
	}
	return projection, nil
}

// ListPipelineRunTriggerRetryAttempts returns durable trigger retry diagnostics for a run.
func (s *server) ListPipelineRunTriggerRetryAttempts(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
	runSlugParam api.RunSlugParam,
) error {
	orgSlug, projectSlug, environmentSlug, parseErr := parseOrgProjectEnvironmentSlugs(
		slugParam,
		projectSlugParam,
		environmentSlugParam,
	)
	if parseErr != nil {
		return parseErr
	}

	runSlug, err := slug.New(runSlugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid run slug: %v", err))
	}

	if err := s.canOrg(c, orgSlug, model.Read, model.ResourcePipelines); err != nil {
		return err
	}

	response, err := s.listRunTriggerRetryAttempts(c.Context(), s.restRelatedReadAccess(c, orgSlug), orgSlug, projectSlug, environmentSlug, runSlug)
	if err != nil {
		return err
	}
	return c.JSON(response)
}

func (s *server) listRunTriggerRetryAttempts(ctx context.Context, access relatedReadAccess, org, project, env, run slug.Slug) (api.PipelineRunTriggerRetryAttemptListResponse, error) {
	// Keep run-not-found behavior identical to the run detail endpoint while
	// letting a real run with no retries return an empty diagnostics list.
	if _, err := s.pipelinesService.GetRun(ctx, org, project, env, run.String()); err != nil {
		return api.PipelineRunTriggerRetryAttemptListResponse{}, mapServiceErrorContext(ctx, err)
	}

	attempts, err := s.pipelineTriggersService.ListPipelineRunTriggerRetryAttempts(ctx, org, project, env, run)
	if err != nil {
		return api.PipelineRunTriggerRetryAttemptListResponse{}, mapServiceErrorContext(ctx, err)
	}

	delegated := authorization.DelegatedSource(ctx) != ""
	if delegated {
		visible := make([]model.PipelineTriggerRetryAttempt, 0, len(attempts))
		for _, attempt := range attempts {
			allowed, err := s.retainedTriggerReadable(ctx, access, org, project, env, attempt.TriggerSlug, attempt.TriggerID, attempt.TriggerRevision)
			if err != nil {
				return api.PipelineRunTriggerRetryAttemptListResponse{}, err
			}
			if !allowed {
				continue
			}
			allowed, err = retainedRetryRunsReadable(ctx, access, project, env, attempt)
			if err != nil {
				return api.PipelineRunTriggerRetryAttemptListResponse{}, err
			}
			if allowed {
				visible = append(visible, attempt)
			}
		}
		attempts = visible
	} else {
		var related []slug.Slug
		for _, attempt := range attempts {
			related = append(related, attempt.RootRunSlug, attempt.RetryOfRunSlug, attempt.RunSlug)
		}
		if err := canReadRelatedRuns(ctx, access, project, env, run, related); err != nil {
			return api.PipelineRunTriggerRetryAttemptListResponse{}, err
		}
	}
	return api.PipelineRunTriggerRetryAttemptListResponse{
		RetryAttempts: toAPIPipelineRunTriggerRetryAttempts(attempts, delegated),
	}, nil
}

func retainedRetryRunsReadable(ctx context.Context, access relatedReadAccess, project, environment slug.Slug, attempt model.PipelineTriggerRetryAttempt) (bool, error) {
	type runTarget struct {
		slug slug.Slug
		id   int64
	}
	runs := []runTarget{{attempt.RootRunSlug, attempt.RootRunID}}
	if attempt.RetryOfRunSlug != attempt.RootRunSlug {
		runs = append(runs, runTarget{attempt.RetryOfRunSlug, attempt.RetryOfRunID})
	}
	if attempt.RunID > 0 {
		runs = append(runs, runTarget{attempt.RunSlug, attempt.RunID})
	}
	for _, run := range runs {
		target := model.AuthorizationTarget{Kind: "runs", ProjectSlug: project, EnvironmentSlug: environment, Slug: run.slug}
		if err := access.checkRetained(ctx, model.ResourcePipelines, target, "", run.id); err != nil {
			return optionalAuthorizationResult(ctx, err)
		}
	}
	return true, nil
}

// ExecutePipeline accepts a pipeline run and returns the queued run record.
func (s *server) ExecutePipeline(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
	pipelineSlugParam api.PipelineSlugParam,
) error {
	orgSlug, projectSlug, environmentSlug, pipelineSlug, parseErr := parseDeploymentSlugs(
		slugParam,
		projectSlugParam,
		environmentSlugParam,
		pipelineSlugParam,
	)
	if parseErr != nil {
		return parseErr
	}

	if err := s.canOrg(c, orgSlug, model.Execute, model.ResourcePipelines); err != nil {
		return err
	}

	var req executePipelineBody
	if err := c.Bind().Body(&req); err != nil {
		return apierror.InvalidRequestBody()
	}

	actor := s.eventActor(c)
	source := pipelineRunSourceSummary(c, actor, executePipelineSourceParameterKeys(c.Body(), req.Input))
	scope := pipelinesvc.ExecutionScope{Org: orgSlug, Project: projectSlug, Environment: environmentSlug, Pipeline: pipelineSlug}
	ctx := c.Context()
	access := s.restRelatedReadAccess(c, orgSlug)
	if err := authorizeBackfillPredecessors(req, scope, func(target model.AuthorizationTarget) error {
		return access.readBackfillRun(ctx, target)
	}); err != nil {
		return err
	}
	admission, err := s.admitPipelineRun(ctx, orgSlug, req)
	if err != nil {
		return pipelineRunStartupError(ctx, err)
	}
	if err := chargeAuthorizedOrganizationAbuseControl(c, orgSlug.String(), "pipeline.run", false); err != nil {
		return err
	}
	run, err := s.startPipelineRun(ctx, scope, req, admission, actor, source)
	if err != nil {
		return pipelineRunStartupError(ctx, err)
	}
	return c.Status(fiber.StatusAccepted).JSON(toAPIPipelineRunRecord(run))
}

type executePipelineBody struct {
	api.ExecutePipelineRequest
	Input pipelineruntimevars.Input `json:"input"`
}

// Continuing requires both executePipeline and getPipelineRun. Keep the
// initiating execution context for the queued job.
func (a relatedReadAccess) readBackfillRun(ctx context.Context, target model.AuthorizationTarget) error {
	a.input.Operation = "getPipelineRun"
	a.input.Action = model.Read
	return a.check(ctx, model.ResourcePipelines, target, "", "")
}

func authorizeBackfillPredecessors(req executePipelineBody, scope pipelinesvc.ExecutionScope, check func(model.AuthorizationTarget) error) error {
	if req.Backfill == nil {
		return nil
	}
	for _, window := range req.Backfill.SourceWindows {
		if window.AfterRunSlug == nil {
			continue
		}
		if len(req.Backfill.SourceWindows) != 1 {
			return apierror.ValidationFailed("A series requires one source.")
		}
		previous, err := slug.New(*window.AfterRunSlug)
		if err != nil {
			return apierror.ValidationFailed("Invalid previous run slug")
		}
		if err := check(model.AuthorizationTarget{Kind: "runs", ProjectSlug: scope.Project, EnvironmentSlug: scope.Environment, Slug: previous}); err != nil {
			return err
		}
	}
	return nil
}

type pipelineRunAdmission struct {
	runSlug, protectedEnvironmentConfirmation *slug.Slug
}

func (s *server) admitPipelineRun(ctx context.Context, org slug.Slug, req executePipelineBody) (pipelineRunAdmission, error) {
	var admission pipelineRunAdmission
	if req.RunSlug != nil {
		runSlug, err := slug.New(*req.RunSlug)
		if err != nil {
			return admission, apierror.ValidationFailed(fmt.Sprintf("Invalid run slug: %v", err))
		}
		admission.runSlug = &runSlug
	}
	if err := protectedConfirmationFromNullableSlug(req.ProtectedEnvironmentConfirmation, &admission.protectedEnvironmentConfirmation); err != nil {
		return admission, apierror.ValidationFailed(fmt.Sprintf("Invalid protected environment confirmation: %v", err))
	}
	return admission, s.admissionService.CheckRunAccess(ctx, org)
}

func pipelineRunStartupError(ctx context.Context, err error) error {
	var apiErr *apierror.Error
	if xerror.As(err, &apiErr) {
		return apiErr
	}
	return mapServiceErrorContext(ctx, err)
}

func (s *server) startPipelineRun(ctx context.Context, scope pipelinesvc.ExecutionScope, req executePipelineBody, admission pipelineRunAdmission, actor model.EventActor, source pipelinerun.RunSourceSummary) (*pipelinesvc.PipelineRunDetail, error) {
	runtimeInput := map[string]any(req.Input)
	if req.Backfill != nil {
		windows := make(map[slug.Slug]pipelinerun.IncrementalSourceWindow, len(req.Backfill.SourceWindows))
		for name, window := range req.Backfill.SourceWindows {
			stepSlug, parseErr := slug.New(name)
			if parseErr != nil {
				return nil, apierror.ValidationFailed("Invalid backfill source step slug")
			}
			requested := pipelinerun.IncrementalSourceWindow{LowerBound: window.LowerBound, UpperBound: window.UpperBound}
			if plan := window.TimeSeries; plan != nil {
				requested.TimeSeries = &pipelinerun.BackfillTimeSeries{Start: plan.Start, End: plan.End, WindowSeconds: plan.WindowSeconds}
			}
			if window.AfterRunSlug != nil {
				requested.AfterRunSlug = slug.Slug(*window.AfterRunSlug)
			}
			windows[stepSlug] = requested
		}
		return s.pipelinesService.StartBackfill(ctx, scope.Org, scope.Project, scope.Environment, scope.Pipeline, admission.runSlug, admission.protectedEnvironmentConfirmation, actor, source, runtimeInput, windows)
	}
	return s.pipelinesService.StartRun(ctx, scope.Org, scope.Project, scope.Environment, scope.Pipeline, admission.runSlug, admission.protectedEnvironmentConfirmation, actor, source, runtimeInput)
}

// RecoverPipelineRun recovers sink delivery using retained inputs in the same runtime scope.
func (s *server) RecoverPipelineRun(c fiber.Ctx, orgParam api.SlugParam, projectParam api.ProjectSlugParam, environmentParam api.EnvironmentSlugParam, runParam api.RunSlugParam) error {
	org, project, environment, err := parseOrgProjectEnvironmentSlugs(orgParam, projectParam, environmentParam)
	if err != nil {
		return err
	}
	runSlug, err := slug.New(runParam)
	if err != nil {
		return apierror.ValidationFailed("Invalid run slug")
	}
	if err := s.canOrg(c, org, model.Execute, model.ResourcePipelines); err != nil {
		return err
	}
	var req api.RecoverPipelineRunRequest
	if err := c.Bind().Body(&req); err != nil {
		return apierror.InvalidRequestBody()
	}
	var confirmation *slug.Slug
	if err := protectedConfirmationFromNullableSlug(req.ProtectedEnvironmentConfirmation, &confirmation); err != nil {
		return apierror.ValidationFailed("Invalid protected environment confirmation")
	}
	if err := chargeAuthorizedOrganizationAbuseControl(c, org.String(), "pipeline.run", false); err != nil {
		return err
	}
	actor := s.eventActor(c)
	principal := s.pipelineValidationHistoryPrincipal(c)
	input := s.routeAuthorizationInput(c, authorization.Input{
		OrgSlug: &org, Action: model.Execute, Resource: model.ResourcePipelines,
		Target: routeAuthorizationTarget(c, model.ResourcePipelines), UserSlug: principal.UserSlug, APIKeySlug: principal.APIKeySlug, APIKeyRoleSlug: principal.APIKeyRoleSlug,
	})
	ctx := pipelinesvc.WithRecoveryPermission(c.Context(), func(ctx context.Context) error {
		_, allowed, err := s.checkOperation(ctx, input)
		if err != nil {
			return err
		}
		if !allowed {
			return authorization.ErrQueuedAuthorityLost
		}
		return s.admissionService.CheckWriteAccess(ctx, org)
	})
	run, recoverErr := s.pipelinesService.RecoverRun(ctx, org, project, environment, runSlug, confirmation, actor, pipelineRunSourceSummary(c, actor, nil))
	if recoverErr != nil {
		// A persisted failed recovery is observable through its run record.
		if run == nil || run.Metadata.Status != "failed" {
			return mapServiceError(recoverErr)
		}
	}
	return c.JSON(toAPIPipelineRunRecord(run))
}

// RevalidatePipeline validates the current pipeline and records non-run diagnostic history.
func (s *server) RevalidatePipeline(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
	pipelineSlugParam api.PipelineSlugParam,
) error {
	orgSlug, projectSlug, environmentSlug, pipelineSlug, parseErr := parseDeploymentSlugs(
		slugParam,
		projectSlugParam,
		environmentSlugParam,
		pipelineSlugParam,
	)
	if parseErr != nil {
		return parseErr
	}

	userSlug, err := s.canOrgUserPrincipal(c, orgSlug, model.Update, model.ResourcePipelines)
	if err != nil {
		return err
	}
	if err := s.canOrg(c, orgSlug, model.Read, model.ResourceDataSources); err != nil {
		return err
	}
	principal := pipelinesvc.ValidationHistoryPrincipal{Source: s.authenticatedSource(c), UserSlug: userSlug}
	scope := pipelinesvc.ExecutionScope{Org: orgSlug, Project: projectSlug, Environment: environmentSlug, Pipeline: pipelineSlug}
	result, err := s.revalidatePipeline(c.Context(), scope, principal)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(result)
}

func (s *server) revalidatePipeline(ctx context.Context, scope pipelinesvc.ExecutionScope, principal pipelinesvc.ValidationHistoryPrincipal) (api.PipelineValidationResultRecord, error) {
	record, err := s.pipelinesService.RevalidatePipeline(ctx, scope.Org, scope.Project, scope.Environment, principal, scope.Pipeline, principal.UserSlug)
	if err != nil {
		return api.PipelineValidationResultRecord{}, err
	}
	return pipelineValidationStatus(ctx, record), nil
}

func pipelineRunSourceEntrypoint(c fiber.Ctx) model.PipelineRunSourceEntrypoint {
	if _, ok := reqctx.GetAPIKeyPrincipal(c); ok {
		return model.PipelineRunSourceEntrypointAPI
	}
	return model.PipelineRunSourceEntrypointUI
}

// pipelineRunSourceSummary builds the required safe run source summary from HTTP
// request context without copying request values, headers, tokens, or credentials.
func pipelineRunSourceSummary(
	c fiber.Ctx,
	actor model.EventActor,
	parameterKeys []string,
) pipelinerun.RunSourceSummary {
	return pipelinerun.RunSourceSummary{
		Type:          pipelineRunSourceTypeForActor(actor),
		Summary:       pipelineRunSourceSummaryForActor(actor),
		Entrypoint:    pipelineRunSourceEntrypoint(c),
		ActorType:     actor.Type,
		ActorSlug:     actor.Slug,
		RequestID:     reqctx.GetRequestID(c.Context()),
		TraceID:       traceIDFromContext(c.Context()),
		ParameterKeys: parameterKeys,
	}
}

// pipelineRunSourceTypeForActor maps the authenticated actor class to the launch source category.
func pipelineRunSourceTypeForActor(actor model.EventActor) model.PipelineRunSourceType {
	if actor.Type == model.EventActorTypeAPIKey {
		return model.PipelineRunSourceTypeAPI
	}
	return model.PipelineRunSourceTypeManual
}

// pipelineRunSourceSummaryForActor returns the operator-facing source label for the actor.
func pipelineRunSourceSummaryForActor(actor model.EventActor) string {
	if actor.Type == model.EventActorTypeAPIKey {
		return "API key run"
	}
	return "Manual run"
}

// traceIDFromContext returns the active OpenTelemetry trace identifier when one is available.
func traceIDFromContext(ctx context.Context) *string {
	spanContext := trace.SpanContextFromContext(ctx)
	if !spanContext.IsValid() {
		return nil
	}
	traceID := spanContext.TraceID().String()
	if traceID == "" {
		return nil
	}
	return &traceID
}

func executePipelineSourceParameterKeys(body []byte, input map[string]any) []string {
	keys := make([]string, 0, 2)
	if requestBodyHasKey(body, "run_slug") {
		keys = append(keys, "run_slug")
	}
	if requestBodyHasKey(body, "protected_environment_confirmation") {
		keys = append(keys, "protected_environment_confirmation")
	}
	keys = append(keys, pipelineruntimevars.InputParameterKeys(input)...)
	sort.Strings(keys)
	return keys
}

func parseOrgProjectSlugs(
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
) (slug.Slug, slug.Slug, error) {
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

func parseDeploymentSlugs(
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
	pipelineSlugParam api.PipelineSlugParam,
) (slug.Slug, slug.Slug, slug.Slug, slug.Slug, error) {
	orgSlug, projectSlug, err := parseOrgProjectSlugs(slugParam, projectSlugParam)
	if err != nil {
		return "", "", "", "", err
	}

	environmentSlug, err := slug.New(environmentSlugParam)
	if err != nil {
		return "", "", "", "", apierror.ValidationFailed(fmt.Sprintf("Invalid environment slug: %v", err))
	}

	pipelineSlug, err := slug.New(pipelineSlugParam)
	if err != nil {
		return "", "", "", "", apierror.ValidationFailed(fmt.Sprintf("Invalid pipeline slug: %v", err))
	}

	return orgSlug, projectSlug, environmentSlug, pipelineSlug, nil
}

func toAPIPipelineRunMetadata(item *pipelinesvc.PipelineRunMetadata) api.PipelineRunMetadata {
	if item == nil {
		return api.PipelineRunMetadata{}
	}

	return api.PipelineRunMetadata{
		EnvironmentSlug:         item.EnvironmentSlug,
		PipelineSlug:            item.PipelineSlug,
		PipelineVersionSpecHash: item.PipelineVersionSpecHash,
		RunSlug:                 item.RunSlug,
		Source:                  toAPIPipelineRunSourceSummary(item.Source),
		RequestId:               item.RequestID,
		Status:                  api.PipelineRunMetadataStatus(item.Status),
		DurationMs:              item.DurationMs,
		StepCount:               item.StepCount,
		StepSlug:                item.StepSlug,
		ErrorSummary:            item.ErrorSummary,
		FailureKind:             toAPIFailureKind(item.FailureKind),
		StartedAt:               item.StartedAt,
		EndedAt:                 item.EndedAt,
		ReplayOfRunSlug:         ptr.StringPtrOrNil(item.ReplayOfRunSlug),
		ReplayFromStep:          ptr.StringPtrOrNil(item.ReplayFromStep),
		Incremental:             toAPIIncrementalSummary(item.Incremental),
		CreatedAt:               item.CreatedAt,
	}
}

func pipelineRunStatus(ctx context.Context, item *pipelinesvc.PipelineRunMetadata) api.PipelineRunMetadata {
	status := toAPIPipelineRunMetadata(item)
	if authorization.DelegatedSource(ctx) != "" {
		status.Source, status.RequestId, status.ErrorSummary = nil, nil, nil
		status.ReplayOfRunSlug = nil
		status.Incremental.BlockedReason, status.Incremental.ReplayBlockedReason = "", ""
	}
	return status
}

func toAPIPipelineRunSourceSummary(source pipelinerun.RunSourceSummary) *api.PipelineRunSourceSummary {
	if !validPipelineRunSourceType(source.Type) ||
		strings.TrimSpace(source.Summary) == "" ||
		!validPipelineRunSourceEntrypoint(source.Entrypoint) ||
		!validEventActorType(source.ActorType) {
		return nil
	}

	var summary api.PipelineRunSourceSummary
	switch source.Type {
	case model.PipelineRunSourceTypeManual:
		if source.Entrypoint != model.PipelineRunSourceEntrypointUI {
			return nil
		}
		if err := summary.FromPipelineRunManualSourceSummary(api.PipelineRunManualSourceSummary{
			Summary:         source.Summary,
			Entrypoint:      api.PipelineRunManualSourceSummaryEntrypointUi,
			ActorType:       api.EventActorType(source.ActorType.String()),
			ActorSlug:       nullableSlugValue(source.ActorSlug),
			RequestId:       source.RequestID,
			TraceId:         source.TraceID,
			ParameterKeys:   source.ParameterKeys,
			SourceEventSlug: nullableSlugValue(source.SourceEventSlug),
			AttemptNumber:   source.AttemptNumber,
			RootRunSlug:     source.RootRunSlug.String(),
			RetryOfRunSlug:  nullableSlugValue(source.RetryOfRunSlug),
		}); err != nil {
			return nil
		}
	case model.PipelineRunSourceTypeAPI:
		if source.Entrypoint != model.PipelineRunSourceEntrypointAPI {
			return nil
		}
		if err := summary.FromPipelineRunAPISourceSummary(api.PipelineRunAPISourceSummary{
			Summary:         source.Summary,
			Entrypoint:      api.PipelineRunAPISourceSummaryEntrypointApi,
			ActorType:       api.EventActorType(source.ActorType.String()),
			ActorSlug:       nullableSlugValue(source.ActorSlug),
			RequestId:       source.RequestID,
			TraceId:         source.TraceID,
			ParameterKeys:   source.ParameterKeys,
			SourceEventSlug: nullableSlugValue(source.SourceEventSlug),
			AttemptNumber:   source.AttemptNumber,
			RootRunSlug:     source.RootRunSlug.String(),
			RetryOfRunSlug:  nullableSlugValue(source.RetryOfRunSlug),
		}); err != nil {
			return nil
		}
	case model.PipelineRunSourceTypeCompletion:
		if source.Entrypoint != model.PipelineRunSourceEntrypointScheduler {
			return nil
		}
		if err := summary.FromPipelineRunCompletionSourceSummary(api.PipelineRunCompletionSourceSummary{
			Summary:         source.Summary,
			Entrypoint:      api.PipelineRunCompletionSourceSummaryEntrypointScheduler,
			ActorType:       api.EventActorType(source.ActorType.String()),
			ActorSlug:       nullableSlugValue(source.ActorSlug),
			RequestId:       source.RequestID,
			TraceId:         source.TraceID,
			ParameterKeys:   source.ParameterKeys,
			SourceEventSlug: nullableSlugValue(source.SourceEventSlug),
			AttemptNumber:   source.AttemptNumber,
			RootRunSlug:     source.RootRunSlug.String(),
			RetryOfRunSlug:  nullableSlugValue(source.RetryOfRunSlug),
		}); err != nil {
			return nil
		}
	case model.PipelineRunSourceTypeSchedule:
		if source.Entrypoint != model.PipelineRunSourceEntrypointScheduler {
			return nil
		}
		schedule := toAPIPipelineRunSourceScheduleSummary(source.Schedule)
		if schedule == nil {
			return nil
		}
		if err := summary.FromPipelineRunScheduleSourceSummary(api.PipelineRunScheduleSourceSummary{
			Summary:         source.Summary,
			Entrypoint:      api.PipelineRunScheduleSourceSummaryEntrypointScheduler,
			ActorType:       api.EventActorType(source.ActorType.String()),
			ActorSlug:       nullableSlugValue(source.ActorSlug),
			RequestId:       source.RequestID,
			TraceId:         source.TraceID,
			ParameterKeys:   source.ParameterKeys,
			SourceEventSlug: nullableSlugValue(source.SourceEventSlug),
			AttemptNumber:   source.AttemptNumber,
			RootRunSlug:     source.RootRunSlug.String(),
			RetryOfRunSlug:  nullableSlugValue(source.RetryOfRunSlug),
			Schedule:        *schedule,
		}); err != nil {
			return nil
		}
	case model.PipelineRunSourceTypeWebhook:
		if source.Entrypoint != model.PipelineRunSourceEntrypointWebhook || source.Webhook == nil {
			return nil
		}
		webhook := source.Webhook
		if webhook.TriggerSlug == "" || webhook.TriggerRevision <= 0 || webhook.DeliveryID == "" ||
			webhook.PayloadDigest == "" || webhook.PayloadSizeBytes < 0 || webhook.ReceivedAt.IsZero() ||
			webhook.VerificationStatus != "verified" {
			return nil
		}
		if err := summary.FromPipelineRunWebhookSourceSummary(api.PipelineRunWebhookSourceSummary{
			Summary:         source.Summary,
			Entrypoint:      api.PipelineRunWebhookSourceSummaryEntrypointWebhook,
			ActorType:       api.EventActorType(source.ActorType.String()),
			ActorSlug:       nullableSlugValue(source.ActorSlug),
			RequestId:       source.RequestID,
			TraceId:         source.TraceID,
			ParameterKeys:   source.ParameterKeys,
			SourceEventSlug: nullableSlugValue(source.SourceEventSlug),
			AttemptNumber:   source.AttemptNumber,
			RootRunSlug:     source.RootRunSlug.String(),
			RetryOfRunSlug:  nullableSlugValue(source.RetryOfRunSlug),
			Webhook: api.PipelineRunSourceWebhookSummary{
				TriggerSlug:        webhook.TriggerSlug.String(),
				TriggerRevision:    webhook.TriggerRevision,
				DeliveryId:         webhook.DeliveryID,
				PayloadDigest:      webhook.PayloadDigest,
				PayloadSizeBytes:   webhook.PayloadSizeBytes,
				ReceivedAt:         webhook.ReceivedAt,
				VerificationStatus: api.PipelineRunSourceWebhookSummaryVerificationStatusVerified,
			},
		}); err != nil {
			return nil
		}
	default:
		return nil
	}
	return &summary
}

// toAPIPipelineRunSourceScheduleSummary maps executable schedule metadata to the API payload.
func toAPIPipelineRunSourceScheduleSummary(
	schedule *pipelinerun.RunSourceScheduleSummary,
) *api.PipelineRunSourceScheduleSummary {
	if schedule == nil ||
		schedule.TriggerSlug == "" ||
		schedule.TriggerRevision <= 0 ||
		strings.TrimSpace(schedule.Cron) == "" ||
		strings.TrimSpace(schedule.Timezone) == "" ||
		schedule.ScheduledFireAt.IsZero() ||
		schedule.ActualFireAt.IsZero() {
		return nil
	}
	misfireResult, ok := toAPIPipelineRunScheduleMisfireResult(schedule.MisfireResult)
	if !ok {
		return nil
	}
	return &api.PipelineRunSourceScheduleSummary{
		TriggerSlug:     schedule.TriggerSlug.String(),
		TriggerRevision: schedule.TriggerRevision,
		Cron:            schedule.Cron,
		Timezone:        schedule.Timezone,
		ScheduledFireAt: schedule.ScheduledFireAt,
		ActualFireAt:    schedule.ActualFireAt,
		MisfireResult:   misfireResult,
	}
}

// toAPIPipelineRunScheduleMisfireResult narrows persisted fire results to executed-run results.
func toAPIPipelineRunScheduleMisfireResult(
	value model.PipelineTriggerScheduleMisfireResult,
) (api.PipelineRunScheduleMisfireResult, bool) {
	switch value {
	case model.PipelineTriggerScheduleMisfireResultOnTime:
		return api.PipelineRunScheduleMisfireResultOnTime, true
	case model.PipelineTriggerScheduleMisfireResultFireOnce:
		return api.PipelineRunScheduleMisfireResultFireOnce, true
	default:
		return "", false
	}
}

// validPipelineRunSourceType checks that an internal run source type can be safely cast to the API enum.
func validPipelineRunSourceType(value model.PipelineRunSourceType) bool {
	return value != model.PipelineRunSourceTypeUnknown && value.IsAPipelineRunSourceType()
}

// validPipelineRunSourceEntrypoint checks that an internal run source entrypoint can be safely cast to the API enum.
func validPipelineRunSourceEntrypoint(value model.PipelineRunSourceEntrypoint) bool {
	return value != model.PipelineRunSourceEntrypointUnknown && value.IsAPipelineRunSourceEntrypoint()
}

// validEventActorType checks that an internal event actor type can be safely cast to the API enum.
func validEventActorType(value model.EventActorType) bool {
	return value != model.EventActorTypeUnknown && value.IsAEventActorType()
}

func toAPIPipelineRunRecord(run *pipelinesvc.PipelineRunDetail) api.PipelineRunRecord {
	result := api.PipelineRunRecord{
		Composition:            toAPIRunComposition(run.Composition),
		Metadata:               toAPIPipelineRunMetadata(&run.Metadata),
		Timeline:               toAPIPipelineRunTimeline(run.Timeline),
		IncrementalDiagnostics: toAPIIncrementalDiagnostics(run.IncrementalDiagnostics),
		ProofLink:              toAPIProofLifecycleLink(run.ProofLink),
	}
	attachReceiptSteps(&result, run.Timeline.ReceiptSteps)
	return result
}

func toAPIProofLifecycleLink(link *pipelinesvc.ProofLifecycleLink) *api.ProofLifecycleLink {
	if link == nil {
		return nil
	}
	return &api.ProofLifecycleLink{
		Kind: api.ProofLifecycleLinkKind(link.Kind.String()), ReceiptId: api.Slug(link.ReceiptSlug),
		Identifier: link.Identifier, LinkedAt: link.LinkedAt, RetainUntil: link.RetainUntil,
		Status: api.ProofLifecycleLinkStatus(link.Status),
	}
}

// toAPIPipelineRunTriggerRetryAttempts maps safe retry diagnostics into API payloads.
func toAPIPipelineRunTriggerRetryAttempts(
	attempts []model.PipelineTriggerRetryAttempt,
	delegated bool,
) []api.PipelineRunTriggerRetryAttempt {
	result := make([]api.PipelineRunTriggerRetryAttempt, len(attempts))
	for i, attempt := range attempts {
		runSlug := attempt.RunSlug.String()
		result[i] = api.PipelineRunTriggerRetryAttempt{
			AttemptSlug:     attempt.AttemptSlug.String(),
			Status:          api.PipelineTriggerRetryAttemptStatus(attempt.Status.String()),
			DecisionReason:  attempt.DecisionReason,
			TriggerSlug:     attempt.TriggerSlug.String(),
			TriggerRevision: attempt.TriggerRevision,
			PipelineSlug:    attempt.PipelineSlug.String(),
			RootRunSlug:     attempt.RootRunSlug.String(),
			RetryOfRunSlug:  attempt.RetryOfRunSlug.String(),
			RunSlug:         &runSlug,
			AttemptNumber:   attempt.AttemptNumber,
			FailureKind:     toAPIPipelineTriggerRetryFailureKind(attempt.FailureKind),
			SourceEventSlug: nullableSlugValue(attempt.SourceEventSlug),
			ScheduledAt:     attempt.ScheduledAt,
			EnqueuedAt:      nullableTimestamp(attempt.EnqueuedAt),
			StartedAt:       nullableTimestamp(attempt.StartedAt),
			CompletedAt:     nullableTimestamp(attempt.CompletedAt),
			ErrorSummary:    attempt.ErrorSummary,
			CreatedAt:       attempt.CreatedAt,
			UpdatedAt:       attempt.UpdatedAt,
		}
		if delegated {
			result[i].DecisionReason, result[i].ErrorSummary, result[i].SourceEventSlug = nil, nil, nil
			if attempt.RunID == 0 {
				result[i].RunSlug = nil
			}
		}
	}
	return result
}

// toAPIPipelineTriggerRetryFailureKind narrows optional model failure kinds to the API enum.
func toAPIPipelineTriggerRetryFailureKind(
	value *model.PipelineTriggerRetryFailureKind,
) *api.PipelineTriggerRetryFailureKind {
	if value == nil || *value == model.PipelineTriggerRetryFailureKindUnknown {
		return nil
	}
	result := api.PipelineTriggerRetryFailureKind(value.String())
	return &result
}

func toAPIIncrementalSummary(
	summary pipelinerun.IncrementalRunSummary,
) api.PipelineRunIncrementalSummary {
	return api.PipelineRunIncrementalSummary{
		Mode:                api.PipelineRunMode(summary.Mode),
		CheckpointStatus:    api.PipelineRunCheckpointStatus(summary.CheckpointStatus),
		SourceStepSlug:      summary.SourceStepSlug,
		BlockedReason:       summary.BlockedReason,
		ReplaySafetyStatus:  runReplaySafetyStatus(summary.ReplaySafetyStatus),
		ReplayBlockedReason: summary.ReplayBlockedReason,
		BackfillSeriesSlug:  summary.BackfillSeriesSlug,
		BackfillChunkIndex:  summary.BackfillChunkIndex,
		BackfillChunkCount:  summary.BackfillChunkCount,
	}
}

func toAPIIncrementalDiagnostics(
	diagnostics pipelinerun.IncrementalRunDiagnostics,
) api.PipelineRunIncrementalDiagnostics {
	sources := make([]api.PipelineRunIncrementalSourceDiagnostic, len(diagnostics.Sources))
	for i, source := range diagnostics.Sources {
		sources[i] = api.PipelineRunIncrementalSourceDiagnostic{
			SourceStepSlug:     source.SourceStepSlug,
			CheckpointKind:     source.CheckpointKind,
			PreviousCheckpoint: toAPICheckpointSummary(source.PreviousCheckpoint),
			Window:             toAPIWindowSummary(source.Window),
			ObservedCheckpoint: toAPICheckpointSummary(source.ObservedCheckpoint),
			CommitResult:       toAPICommitResult(source.CommitResult),
		}
	}
	return api.PipelineRunIncrementalDiagnostics{
		Sources: sources,
		ReplaySafety: api.PipelineRunReplaySafety{
			Status:        runReplaySafetyStatus(diagnostics.ReplaySafety.Status),
			BlockedSink:   diagnostics.ReplaySafety.BlockedSink,
			BlockedReason: diagnostics.ReplaySafety.BlockedReason,
		},
	}
}

func runReplaySafetyStatus(status string) api.PipelineRunReplaySafetyStatus {
	if status == "" {
		// Historical attempts without recorded evidence cannot establish safe replay.
		return api.PipelineRunReplaySafetyStatusBlocked
	}
	return api.PipelineRunReplaySafetyStatus(status)
}

func toAPICheckpointSummary(
	summary pipelinerun.IncrementalCheckpointSummary,
) api.PipelineRunCheckpointSummary {
	return api.PipelineRunCheckpointSummary{
		Summary:         summary.Summary,
		DisplayMetadata: optionalAPIMetadata(summary.DisplayMetadata),
		RawValueExposed: summary.RawValueExposed,
	}
}

func toAPIWindowSummary(
	summary pipelinerun.IncrementalCheckpointWindowSummary,
) api.PipelineRunSourceWindowSummary {
	return api.PipelineRunSourceWindowSummary{
		Summary:         summary.Summary,
		LowerBound:      optionalAPIString(summary.LowerBound),
		UpperBound:      optionalAPIString(summary.UpperBound),
		DisplayMetadata: optionalAPIMetadata(summary.DisplayMetadata),
		RawValueExposed: summary.RawValueExposed,
	}
}

func toAPICommitResult(
	result pipelinerun.IncrementalCheckpointCommitResult,
) api.PipelineRunCheckpointCommitResult {
	return api.PipelineRunCheckpointCommitResult{
		Status:        api.PipelineRunCheckpointStatus(result.Status),
		BlockedByStep: result.BlockedByStep,
		BlockedReason: result.BlockedReason,
	}
}

func optionalAPIString(value string) *string {
	if strings.TrimSpace(value) == "" {
		return nil
	}
	return &value
}

func optionalAPIMetadata(value map[string]any) *map[string]interface{} {
	if len(value) == 0 {
		return nil
	}
	return &value
}

func toAPIPipelineRunTimeline(timeline pipelinerun.RunTimeline) api.PipelineRunTimeline {
	events := make([]api.PipelineRunTimelineEvent, len(timeline.Events))
	for i, event := range timeline.Events {
		events[i] = api.PipelineRunTimelineEvent{
			At:     event.At,
			Type:   event.Type,
			Step:   optionalStepSlug(event.Step),
			Status: event.Status,
		}
	}

	snapshots := make([]api.PipelineRunStepSnapshot, len(timeline.Snapshots))
	for i, snapshot := range timeline.Snapshots {
		var operationType *string
		if snapshot.Input.OperationType != "" {
			op := snapshot.Input.OperationType
			operationType = &op
		}

		var operationRef *api.Slug
		if snapshot.Input.OperationRef != "" {
			ref := api.Slug(snapshot.Input.OperationRef)
			operationRef = &ref
		}

		var dataSourceSlug *api.Slug
		if snapshot.Input.DataSourceSlug != "" {
			value := api.Slug(snapshot.Input.DataSourceSlug)
			dataSourceSlug = &value
		}

		var usesInline *bool
		if snapshot.Input.UsesInline {
			useInline := true
			usesInline = &useInline
		}

		snapshots[i] = api.PipelineRunStepSnapshot{
			Step: string(snapshot.Step),
			Kind: optionalPipelineStepKind(snapshot.Kind),
			Input: api.PipelineRunStepInputSnapshot{
				OrganizationSlug:    string(snapshot.Input.OrganizationSlug),
				EnvironmentSlug:     string(snapshot.Input.EnvironmentSlug),
				DataSourceSlug:      dataSourceSlug,
				OperationType:       operationType,
				OperationRef:        operationRef,
				UsesInline:          usesInline,
				ParameterKeys:       snapshot.Input.ParameterKeys,
				EventInput:          toAPIPipelineRunEventInputSummary(snapshot.Input.EventInput),
				SinkReplayStrategy:  optionalSinkReplayStrategy(snapshot.Input.SinkReplayStrategy),
				SinkReplayMethod:    optionalAPIString(snapshot.Input.SinkReplayMethod),
				SinkReplayDecision:  optionalAPIString(snapshot.Input.SinkReplayDecision),
				SinkEffectState:     optionalSinkEffectState(snapshot.Input.SinkEffectState),
				SinkDeliveryOutcome: optionalSinkDeliveryOutcome(snapshot.Input.SinkDeliveryOutcome),
				SinkRecoveryHint:    sinkRecoveryHint(snapshot.Input),
			},
			Output: toAPIPipelineRunStepOutputSnapshot(snapshot.Output),
		}
	}

	return api.PipelineRunTimeline{
		CompiledPlanDigest: optionalCheckString(timeline.CompiledPlanDigest), Revision: optionalCheckRevision(timeline.Revision),
		WorkerObservedAt:           timeline.WorkerObservedAt,
		DeploymentResolutionDigest: optionalCheckString(timeline.DeploymentResolutionDigest),
		StructuralChecks:           toAPIStructuralChecks(timeline.StructuralChecks),
		RunSlug:                    timeline.RunSlug,
		PipelineSlug:               string(timeline.PipelineSlug),
		EnvironmentSlug:            string(timeline.EnvironmentSlug),
		Status:                     api.PipelineRunTimelineStatus(timeline.Status),
		ReplayOfRunSlug:            ptr.StringPtrOrNil(timeline.ReplayOfRunSlug),
		Events:                     events,
		Snapshots:                  snapshots,
		Failure:                    toAPIPipelineRunFailureContext(timeline.Failure),
	}
}

func toAPIPipelineRunEventInputSummary(
	summary *pipelinerun.EventInputSummary,
) *api.PipelineRunEventInputSummary {
	if summary == nil {
		return nil
	}

	return &api.PipelineRunEventInputSummary{
		Keys:            append([]string(nil), summary.Keys...),
		Representation:  api.PipelineRunEventInputSummaryRepresentation(summary.Representation.String()),
		SizeBytes:       summary.SizeBytes,
		DigestAlgorithm: api.PipelineRunEventInputSummaryDigestAlgorithm(summary.DigestAlgorithm),
		Digest:          summary.Digest,
	}
}

func toAPIPipelineRunStepOutputSnapshot(
	output *pipelinerun.StepOutputSnapshot,
) *api.PipelineRunStepOutputSnapshot {
	if output == nil {
		return nil
	}

	return &api.PipelineRunStepOutputSnapshot{
		ResultType:    output.ResultType,
		VendorType:    output.VendorType,
		DurationMs:    output.DurationMs,
		OperationType: optionalString(output.OperationType),
		Details:       toAPIPipelineRunStepOutputDetails(output.Details),
	}
}

// toAPIPipelineRunStepOutputDetails maps typed runtime snapshot details into the OpenAPI union wrapper.
func toAPIPipelineRunStepOutputDetails(
	details *pipelinerun.StepOutputDetails,
) api.PipelineRunStepOutputDetails {
	var output api.PipelineRunStepOutputDetails
	if details == nil {
		_ = output.FromPipelineRunUnknownOutputDetails(api.PipelineRunUnknownOutputDetails{})
		return output
	}

	switch details.Kind {
	case pipelinerun.StepOutputDetailKindRows:
		_ = output.FromPipelineRunRowsOutputDetails(api.PipelineRunRowsOutputDetails{
			RowCount:    intValue(details.RowCount),
			ColumnNames: optionalStringSlice(details.ColumnNames),
		})
	case pipelinerun.StepOutputDetailKindDocuments:
		_ = output.FromPipelineRunDocumentsOutputDetails(api.PipelineRunDocumentsOutputDetails{
			DocumentCount: details.DocumentCount,
		})
	case pipelinerun.StepOutputDetailKindHTTPResponse:
		_ = output.FromPipelineRunHTTPResponseOutputDetails(api.PipelineRunHTTPResponseOutputDetails{
			StatusCode: intValue(details.StatusCode),
			File:       filePayloadMetadataToAPI(details.File),
		})
	case pipelinerun.StepOutputDetailKindFileRead:
		_ = output.FromPipelineRunFileReadOutputDetails(api.PipelineRunFileReadOutputDetails{
			TargetPath:  optionalStringPtr(details.TargetPath),
			RowCount:    details.RowCount,
			ColumnNames: optionalStringSlice(details.ColumnNames),
			File:        filePayloadMetadataToAPI(details.File),
		})
	case pipelinerun.StepOutputDetailKindFileWrite:
		_ = output.FromPipelineRunFileWriteOutputDetails(api.PipelineRunFileWriteOutputDetails{
			TargetPath:   stringValue(details.TargetPath),
			WrittenRows:  details.WrittenRows,
			WrittenBytes: details.WrittenBytes,
			File:         filePayloadMetadataToAPI(details.File),
		})
	default:
		_ = output.FromPipelineRunUnknownOutputDetails(api.PipelineRunUnknownOutputDetails{})
	}

	return output
}

// optionalStringPtr returns a copied string pointer only when the value is present and non-empty.
func optionalStringPtr(value *string) *string {
	if value == nil {
		return nil
	}
	return optionalString(*value)
}

// stringValue returns the pointed value, or an empty string for absent optional data.
func stringValue(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

// optionalStringSlice returns a pointer only when the copied slice has values.
func optionalStringSlice(values []string) *[]string {
	if len(values) == 0 {
		return nil
	}
	copied := append([]string(nil), values...)
	return &copied
}

// intValue returns zero when a detail omits an integer that the public schema requires.
func intValue(value *int) int {
	if value == nil {
		return 0
	}
	return *value
}

func toAPIPipelineRunFailureContext(
	failure *pipelinerun.FailureContext,
) *api.PipelineRunFailureContext {
	if failure == nil {
		return nil
	}

	return &api.PipelineRunFailureContext{
		Step:           string(failure.Step),
		Error:          failure.Error,
		At:             failure.At,
		Kind:           toAPIFailureKindValue(failure.Kind),
		Side:           toAPIFailureSideValue(failure.Side),
		ReasonCode:     toAPIFailureReasonCode(failure.ReasonCode),
		DataSourceSlug: optionalString(failure.DataSourceSlug),
		ActionHint:     optionalString(failure.ActionHint),
		Contract:       toAPIPipelineRunContractFailureDiagnostic(failure.Contract),
	}
}

func toAPIPipelineRunContractFailureDiagnostic(
	contract *pipelinerun.ContractFailureDiagnostic,
) *api.PipelineRunContractFailureDiagnostic {
	if contract == nil {
		return nil
	}

	return &api.PipelineRunContractFailureDiagnostic{
		ContractName:   contract.ContractName,
		FieldName:      contract.FieldName,
		Rule:           contract.Rule,
		ViolationCount: contract.ViolationCount,
		ReasonCode:     contract.ReasonCode.String(),
	}
}

func toAPIFailureKindValue(kind string) api.PipelineRunFailureKind {
	switch kind {
	case string(api.PipelineRunFailureKindDataSource):
		return api.PipelineRunFailureKindDataSource
	case string(api.PipelineRunFailureKindPlatform):
		return api.PipelineRunFailureKindPlatform
	default:
		return api.PipelineRunFailureKindPlatform
	}
}

func toAPIFailureSideValue(side string) api.PipelineRunFailureSide {
	switch side {
	case string(api.PipelineRunFailureSideSource):
		return api.PipelineRunFailureSideSource
	case string(api.PipelineRunFailureSideSink):
		return api.PipelineRunFailureSideSink
	case string(api.PipelineRunFailureSideTransform):
		return api.PipelineRunFailureSideTransform
	case string(api.PipelineRunFailureSideConnector):
		return api.PipelineRunFailureSideConnector
	default:
		return api.PipelineRunFailureSideTransform
	}
}

func toAPIFailureKind(kind *string) *api.PipelineRunFailureKind {
	if kind == nil {
		return nil
	}
	k := toAPIFailureKindValue(*kind)
	return &k
}

// toAPIFailureReasonCode narrows internal runtime reason codes to the public API enum.
func toAPIFailureReasonCode(
	reasonCode pipelinerun.FailureReasonCode,
) *api.PipelineRunFailureReasonCode {
	if reasonCode == pipelinerun.FailureReasonCodeUnknown || !reasonCode.IsAFailureReasonCode() {
		return nil
	}
	code := api.PipelineRunFailureReasonCode(reasonCode.String())
	return &code
}

func optionalStepSlug(step slug.Slug) *string {
	if step == "" {
		return nil
	}
	value := step.String()
	return &value
}

func nullableSlugValue(value *slug.Slug) *api.NullableSlug {
	if value == nil || *value == "" {
		return nil
	}
	ret := value.String()
	return &ret
}

func optionalString(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}

// optionalPipelineStepKind maps a captured runtime step kind into the generated API enum.
func optionalPipelineStepKind(value string) *api.PipelineStepKind {
	kind := api.PipelineStepKind(strings.TrimSpace(value))
	if !kind.Valid() {
		return nil
	}
	return &kind
}

func pipelineReconcileRequestToService(
	req api.PipelineReconcileRequest,
) (pipelinesvc.ReconcilePipelinesRequest, error) {
	serviceReq := pipelinesvc.ReconcilePipelinesRequest{}
	if expected := req.ExpectedSource; expected != nil {
		dataSourceSlug, err := slug.New(expected.DataSourceSlug)
		if err != nil {
			return serviceReq, xerror.InvalidInput(xerror.Slug)
		}
		serviceReq.ExpectedSource = &pipelinesvc.ReconcilePipelinesExpectedSource{
			DataSourceSlug: dataSourceSlug, Repo: expected.Repo, Ref: expected.Ref, Commit: expected.Commit,
		}
	}
	if req.DryRun != nil {
		serviceReq.DryRun = *req.DryRun
	}
	if req.PipelineDir != nil {
		serviceReq.PipelineDir = *req.PipelineDir
	}
	if req.PipelineSlugs != nil {
		pipelineSlugs := make([]slug.Slug, 0, len(*req.PipelineSlugs))
		for _, raw := range *req.PipelineSlugs {
			pipelineSlug, err := slug.New(raw)
			if err != nil {
				return pipelinesvc.ReconcilePipelinesRequest{}, xerror.InvalidInput(xerror.Slug).
					Detailf("invalid pipeline slug %q", raw)
			}
			pipelineSlugs = append(pipelineSlugs, pipelineSlug)
		}
		serviceReq.PipelineSlugs = pipelineSlugs
	}
	return serviceReq, nil
}

func toAPIPipelineReconcileResponse(
	result *pipelinesvc.ReconcilePipelinesResult,
) api.PipelineReconcileResponse {
	if result == nil {
		result = &pipelinesvc.ReconcilePipelinesResult{}
	}

	return api.PipelineReconcileResponse{
		DryRun:                 result.DryRun,
		PipelineDir:            result.PipelineDir,
		RequestedPipelineSlugs: toAPISlugs(result.RequestedPipelineSlugs),
		Source: api.PipelineReconcileSourceMetadata{
			DataSourceSlug: toAPINullableSlug(result.Source.DataSourceSlug),
			Repo:           result.Source.Repo,
			Ref:            result.Source.Ref,
			Commit:         result.Source.Commit,
		},
		Summary: api.PipelineReconcileSummary{
			Scanned:    result.Summary.Scanned,
			Synced:     result.Summary.Synced,
			Deleted:    result.Summary.Deleted,
			Skipped:    result.Summary.Skipped,
			Failed:     result.Summary.Failed,
			DriftReset: result.Summary.DriftReset,
		},
		Synced:      toAPIPipelineReconcileSynced(result.Synced),
		Deleted:     toAPIPipelineReconcileDeleted(result.Deleted),
		Skipped:     toAPIPipelineReconcileSkipped(result.Skipped),
		DriftResets: toAPIPipelineReconcileDriftResets(result.DriftResets),
		Failures:    toAPIPipelineReconcileFailures(result.Failures),
	}
}

func toAPIPipelineValidationResponse(
	result *pipelinesvc.PipelineValidationResult,
) api.PipelineValidationResponse {
	if result == nil {
		return api.PipelineValidationResponse{
			Valid:             false,
			Diagnostics:       []api.PipelineValidationDiagnostic{},
			DataSourceRefSync: emptyAPIPipelineDataSourceRefSyncResult(),
		}
	}

	return api.PipelineValidationResponse{
		Valid:             result.Valid,
		Diagnostics:       toAPIPipelineValidationDiagnostics(result.Diagnostics),
		ImpactReport:      toAPIDriftImpactReportPreviewPtr(result.ImpactReport),
		DataSourceRefSync: toAPIPipelineDataSourceRefSyncResult(result.DataSourceRefSync),
	}
}

func toAPIPipelineValidationResultRecord(
	record *pipelinesvc.PipelineValidationResultRecord,
) api.PipelineValidationResultRecord {
	if record == nil {
		return api.PipelineValidationResultRecord{
			Source:      api.PipelineValidationResultSource(pipelinesvc.PipelineValidationResultSourceUnknown.String()),
			Diagnostics: []api.PipelineValidationDiagnostic{},
		}
	}

	return api.PipelineValidationResultRecord{
		ValidationSlug:   record.Slug.String(),
		ProjectSlug:      record.ProjectSlug.String(),
		EnvironmentSlug:  record.EnvironmentSlug.String(),
		PipelineSlug:     record.PipelineSlug.String(),
		Source:           api.PipelineValidationResultSource(record.Source.String()),
		Valid:            record.Valid,
		SpecHash:         record.SpecHash,
		Diagnostics:      toAPIPipelineValidationDiagnostics(record.Diagnostics),
		ImpactReportSlug: nullableSlug(record.ImpactReportSlug),
		CreatedAt:        record.CreatedAt,
		UpdatedAt:        record.UpdatedAt,
	}
}

func toAPIPipelineValidationDiagnostics(
	input []pipelinesvc.PipelineValidationDiagnostic,
) []api.PipelineValidationDiagnostic {
	if input == nil {
		return []api.PipelineValidationDiagnostic{}
	}

	diagnostics := make([]api.PipelineValidationDiagnostic, len(input))
	for i, diagnostic := range input {
		diagnostics[i] = api.PipelineValidationDiagnostic{
			Severity: api.PipelineValidationDiagnosticSeverity(diagnostic.Severity),
			Code:     diagnostic.Code,
			Field:    diagnostic.Field,
			Message:  diagnostic.Message,
		}
		if diagnostic.StepSlug != nil {
			stepSlug := *diagnostic.StepSlug
			diagnostics[i].StepSlug = &stepSlug
		}
		if diagnostic.DataSourceRef != nil {
			dataSourceRef := *diagnostic.DataSourceRef
			diagnostics[i].DataSourceRef = &dataSourceRef
		}
		if diagnostic.DataSourceRefSlug != nil {
			refSlug := *diagnostic.DataSourceRefSlug
			diagnostics[i].DataSourceRefSlug = &refSlug
		}
		if diagnostic.ResolvedDataSourceSlug != nil {
			resolvedSlug := *diagnostic.ResolvedDataSourceSlug
			diagnostics[i].ResolvedDataSourceSlug = &resolvedSlug
		}
		if diagnostic.EnvironmentSlug != nil {
			environmentSlug := *diagnostic.EnvironmentSlug
			diagnostics[i].EnvironmentSlug = &environmentSlug
		}
		if diagnostic.DataSourceType != nil {
			dsType := api.DataSourceType(diagnostic.DataSourceType.String())
			diagnostics[i].DataSourceType = &dsType
		}
		if diagnostic.ExpectedDataSourceType != nil {
			dsType := api.DataSourceType(diagnostic.ExpectedDataSourceType.String())
			diagnostics[i].ExpectedDataSourceType = &dsType
		}
		if diagnostic.RequiredCapability != nil {
			capability := api.DataSourceRefCapability(diagnostic.RequiredCapability.String())
			diagnostics[i].RequiredCapability = &capability
		}
	}

	return diagnostics
}

func pipelineValidationStatus(ctx context.Context, record *pipelinesvc.PipelineValidationResultRecord) api.PipelineValidationResultRecord {
	status := toAPIPipelineValidationResultRecord(record)
	if authorization.DelegatedSource(ctx) != "" {
		status.Diagnostics = []api.PipelineValidationDiagnostic{}
		status.ImpactReportSlug = nil
	}
	return status
}

func toAPIDriftImpactReportPreviewPtr(report *pipelinesvc.DriftImpactReport) *api.DriftImpactReportPreview {
	if report == nil {
		return nil
	}
	out := api.DriftImpactReportPreview{
		Severity: api.DriftImpactReportSeverity(report.Severity.String()),
		Summary:  report.Summary,
		Changes:  toAPIDriftImpactChanges(report.Changes),
		Impacts:  toAPIDriftImpactImpacts(report.Impacts),
	}
	return &out
}

func toAPIDriftImpactReports(ctx context.Context, reports []*pipelinesvc.DriftImpactReport) []api.DriftImpactReport {
	out := make([]api.DriftImpactReport, len(reports))
	for i, report := range reports {
		out[i] = driftImpactReportStatus(ctx, report)
	}
	return out
}

func driftImpactReportStatus(ctx context.Context, report *pipelinesvc.DriftImpactReport) api.DriftImpactReport {
	status := toAPIDriftImpactReport(report)
	if authorization.DelegatedSource(ctx) != "" {
		status.Summary = ""
		status.Changes, status.Impacts = []api.DriftImpactChange{}, []api.DriftImpactImpact{}
	}
	return status
}

func toAPIDriftImpactReport(report *pipelinesvc.DriftImpactReport) api.DriftImpactReport {
	if report == nil {
		return api.DriftImpactReport{
			Changes: []api.DriftImpactChange{},
			Impacts: []api.DriftImpactImpact{},
		}
	}
	return api.DriftImpactReport{
		Slug:           report.Slug.String(),
		ReportType:     api.DriftImpactReportReportType(report.ReportType.String()),
		Status:         api.DriftImpactReportStatus(report.Status.String()),
		Severity:       api.DriftImpactReportSeverity(report.Severity.String()),
		Summary:        report.Summary,
		Changes:        toAPIDriftImpactChanges(report.Changes),
		Impacts:        toAPIDriftImpactImpacts(report.Impacts),
		ProjectSlug:    apiSlugValue(report.ProjectSlug),
		PipelineSlug:   apiSlugPtr(report.PipelineSlug),
		DataSourceSlug: apiSlugPtr(report.DataSourceSlug),
		CreatedAt:      report.CreatedAt,
		SupersededAt:   report.SupersededAt,
	}
}

func toAPIDriftImpactChanges(changes []pipelinedrift.Change) []api.DriftImpactChange {
	out := make([]api.DriftImpactChange, len(changes))
	for i, change := range changes {
		out[i] = api.DriftImpactChange{
			Kind:       change.Kind,
			Path:       change.Path,
			Before:     apiDriftImpactStringValue(change.Before),
			After:      apiDriftImpactStringValue(change.After),
			Severity:   api.DriftImpactReportSeverity(change.Severity.String()),
			ReasonCode: change.ReasonCode,
		}
	}
	return out
}

func apiDriftImpactStringValue(value string) *api.DriftImpactValue {
	out := api.DriftImpactValue{}
	_ = out.FromDriftImpactValue0(value)
	return &out
}

func toAPIDriftImpactImpacts(impacts []pipelinedrift.Impact) []api.DriftImpactImpact {
	out := make([]api.DriftImpactImpact, len(impacts))
	for i, impact := range impacts {
		out[i] = api.DriftImpactImpact{
			Kind:         api.DriftImpactImpactKind(impact.Kind),
			PipelineSlug: nullableStringSlug(optionalString(impact.PipelineSlug)),
			StepSlug:     nullableStringSlug(optionalString(impact.StepSlug)),
			EdgeSlug:     optionalString(impact.EdgeSlug),
			Severity:     api.DriftImpactReportSeverity(impact.Severity.String()),
			Message:      impact.Message,
		}
	}
	return out
}

func apiSlugValue(value *slug.Slug) api.Slug {
	if value == nil {
		return ""
	}
	return value.String()
}

func apiSlugPtr(value *slug.Slug) *api.Slug {
	if value == nil {
		return nil
	}
	out := value.String()
	return &out
}

func toAPISlugs(values []slug.Slug) []api.Slug {
	out := make([]api.Slug, len(values))
	for i, value := range values {
		out[i] = value.String()
	}
	return out
}

func toAPINullableSlug(value *slug.Slug) *api.NullableSlug {
	if value == nil {
		return nil
	}
	out := value.String()
	return &out
}

func toAPIPipelineReconcileSynced(
	items []pipelinesvc.ReconcilePipelinesSyncedPipeline,
) []api.PipelineReconcileSyncedPipeline {
	out := make([]api.PipelineReconcileSyncedPipeline, len(items))
	for i, item := range items {
		out[i] = api.PipelineReconcileSyncedPipeline{
			PipelineSlug: item.PipelineSlug.String(),
			SourcePath:   item.SourcePath,
			SpecHash:     item.SpecHash,
		}
	}
	return out
}

func toAPIPipelineReconcileDeleted(
	items []pipelinesvc.ReconcilePipelinesDeletedPipeline,
) []api.PipelineReconcileDeletedPipeline {
	out := make([]api.PipelineReconcileDeletedPipeline, len(items))
	for i, item := range items {
		out[i] = api.PipelineReconcileDeletedPipeline{
			PipelineSlug:       item.PipelineSlug.String(),
			PreviousSourcePath: item.PreviousSourcePath,
		}
	}
	return out
}

func toAPIPipelineReconcileSkipped(
	items []pipelinesvc.ReconcilePipelinesSkippedPipeline,
) []api.PipelineReconcileSkippedPipeline {
	out := make([]api.PipelineReconcileSkippedPipeline, len(items))
	for i, item := range items {
		out[i] = api.PipelineReconcileSkippedPipeline{
			PipelineSlug: item.PipelineSlug.String(),
			SourcePath:   item.SourcePath,
			Reason:       toAPIPipelineReconcileSkippedReason(item.Reason),
		}
	}
	return out
}

func toAPIPipelineReconcileSkippedReason(reason string) api.PipelineReconcileSkippedReason {
	switch reason {
	case string(api.PipelineReconcileSkippedReasonFilteredOut):
		return api.PipelineReconcileSkippedReasonFilteredOut
	case string(api.PipelineReconcileSkippedReasonNotGitManaged):
		return api.PipelineReconcileSkippedReasonNotGitManaged
	default:
		return api.PipelineReconcileSkippedReasonFilteredOut
	}
}

func toAPIPipelineReconcileDriftResets(
	items []pipelinesvc.ReconcilePipelinesDriftReset,
) []api.PipelineReconcileDriftReset {
	out := make([]api.PipelineReconcileDriftReset, len(items))
	for i, item := range items {
		out[i] = api.PipelineReconcileDriftReset{
			PipelineSlug:     item.PipelineSlug.String(),
			SourcePath:       item.SourcePath,
			PreviousSpecHash: item.PreviousSpecHash,
			AppliedSpecHash:  item.AppliedSpecHash,
		}
	}
	return out
}

func toAPIPipelineReconcileFailures(
	items []pipelinesvc.ReconcilePipelinesFailure,
) []api.PipelineReconcileFailure {
	out := make([]api.PipelineReconcileFailure, len(items))
	for i, item := range items {
		out[i] = api.PipelineReconcileFailure{
			PipelinePath: item.PipelinePath,
			PipelineSlug: toAPINullableSlug(item.PipelineSlug),
			Stage:        toAPIPipelineReconcileFailureStage(item.Stage),
			Message:      item.Message,
		}
	}
	return out
}

func toAPIPipelineReconcileFailureStage(stage string) api.PipelineReconcileFailureStage {
	switch stage {
	case string(api.PipelineReconcileFailureStageRead):
		return api.PipelineReconcileFailureStageRead
	case string(api.PipelineReconcileFailureStageLoad):
		return api.PipelineReconcileFailureStageLoad
	case string(api.PipelineReconcileFailureStageMarshal):
		return api.PipelineReconcileFailureStageMarshal
	case string(api.PipelineReconcileFailureStageSource):
		return api.PipelineReconcileFailureStageSource
	case string(api.PipelineReconcileFailureStageTransaction):
		return api.PipelineReconcileFailureStageTransaction
	default:
		return api.PipelineReconcileFailureStageTransaction
	}
}

func toAPIPipelineRef(item *pipelinesvc.PipelineSummary) (api.PipelineRef, error) {
	if item == nil {
		return api.PipelineRef{}, xerror.Unexpected().Detail("pipeline summary is missing")
	}
	sourcePath, sourceRef, lastAppliedCommit, err := pipelineGitProvenance(item)
	if err != nil {
		return api.PipelineRef{}, err
	}

	return api.PipelineRef{
		Slug:                   item.Slug.String(),
		Name:                   item.Name,
		SyncStatus:             api.PipelineSyncStatus(item.SyncStatus.String()),
		SourcePath:             sourcePath,
		SourceRef:              sourceRef,
		LastAppliedCommit:      lastAppliedCommit,
		CurrentVersionSpecHash: item.CurrentVersionSpecHash,
		HasDraft:               item.HasDraft,
		CreatedAt:              item.CreatedAt,
		UpdatedAt:              item.UpdatedAt,
	}, nil
}

func toAPIPipeline(orgSlug slug.Slug, item *pipelinesvc.PipelineDetail) (api.Pipeline, error) {
	if item == nil || item.Summary == nil || item.Spec == nil {
		return api.Pipeline{}, xerror.Unexpected().With(
			xerror.Unexpected().Detail("pipeline detail is incomplete"),
		)
	}

	spec, err := pipelineSpecToAPI(item.Spec)
	if err != nil {
		return api.Pipeline{}, err
	}
	sourcePath, sourceRef, lastAppliedCommit, err := pipelineGitProvenance(item.Summary)
	if err != nil {
		return api.Pipeline{}, err
	}

	var draft *api.PipelineDraft
	if item.Draft != nil {
		mappedDraft, mapErr := toAPIPipelineDraft(item.Draft)
		if mapErr != nil {
			return api.Pipeline{}, mapErr
		}
		draft = &mappedDraft
	}

	return api.Pipeline{
		Slug:                   item.Summary.Slug.String(),
		Name:                   item.Summary.Name,
		HasDraft:               item.Summary.HasDraft,
		HasPendingSpec:         new(item.HasPendingSpec),
		SyncStatus:             api.PipelineSyncStatus(item.Summary.SyncStatus.String()),
		SourcePath:             sourcePath,
		SourceRef:              sourceRef,
		LastAppliedCommit:      lastAppliedCommit,
		CurrentVersionSpecHash: item.Summary.CurrentVersionSpecHash,
		CreatedAt:              item.Summary.CreatedAt,
		UpdatedAt:              item.Summary.UpdatedAt,
		Spec:                   spec,
		Draft:                  draft,
	}, nil
}

func pipelineGitProvenance(item *pipelinesvc.PipelineSummary) (string, string, string, error) {
	if item == nil || item.SourcePath == nil || strings.TrimSpace(*item.SourcePath) == "" ||
		item.SourceRef == nil || strings.TrimSpace(*item.SourceRef) == "" ||
		item.LastAppliedCommit == nil || strings.TrimSpace(*item.LastAppliedCommit) == "" {
		return "", "", "", xerror.Unexpected().Detail(
			"materialized pipeline is missing required Git provenance",
		)
	}
	return strings.TrimSpace(*item.SourcePath),
		strings.TrimSpace(*item.SourceRef),
		strings.TrimSpace(*item.LastAppliedCommit),
		nil
}

func requestBodyHasKey(body []byte, key string) bool {
	if len(body) == 0 {
		return false
	}

	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		return false
	}
	_, ok := raw[key]
	return ok
}

func toAPIPipelineDeployment(item *pipelinesvc.PipelineDeploymentDetail) api.PipelineDeployment {
	if item == nil {
		return api.PipelineDeployment{
			DataSourceRefSync: emptyAPIPipelineDataSourceRefSyncResult(),
			ProofLink:         nil,
		}
	}

	return api.PipelineDeployment{
		Revision:                     item.Revision,
		CurrentResolutionDigest:      item.CurrentResolutionDigest,
		PreviousResolutionDigest:     item.PreviousResolutionDigest,
		PipelineSlug:                 item.PipelineSlug.String(),
		ProjectSlug:                  item.ProjectSlug.String(),
		EnvironmentSlug:              item.EnvironmentSlug.String(),
		CurrentVersionSpecHash:       item.CurrentVersionSpecHash,
		CurrentVersionShortSpecHash:  item.CurrentVersionShortSpecHash,
		PreviousVersionSpecHash:      item.PreviousVersionSpecHash,
		PreviousVersionShortSpecHash: item.PreviousVersionShortSpecHash,
		DeployedByActorType:          api.EventActorType(item.DeployedByActorType),
		DeployedByActorSlug:          nullableStringSlug(item.DeployedByActorSlug),
		DeployedAt:                   item.DeployedAt,
		UpdatedAt:                    item.UpdatedAt,
		DataSourceRefSync:            toAPIPipelineDataSourceRefSyncResult(item.DataSourceRefSync),
		ProofLink:                    toAPIProofLifecycleLink(item.ProofLink),
	}
}

// toAPIPipelineDataSourceRefSyncResult maps service ref sync evidence to API DTOs.
func toAPIPipelineDataSourceRefSyncResult(
	result *datasourcerefssvc.PipelineDataSourceRefSyncResult,
) api.PipelineDataSourceRefSyncResult {
	if result == nil {
		return emptyAPIPipelineDataSourceRefSyncResult()
	}
	refs := make([]api.PipelineDataSourceRefSyncItem, len(result.Items))
	for i, item := range result.Items {
		refs[i] = api.PipelineDataSourceRefSyncItem{
			DataSourceRefSlug:    item.RefSlug.String(),
			DataSourceType:       dataSourceTypeToNullableAPI(item.DataSourceType),
			PipelineSlug:         item.PipelineSlug.String(),
			RequiredCapabilities: dataSourceRefCapabilitiesToAPI(item.RequiredCapabilities),
			Status:               api.PipelineDataSourceRefSyncStatus(item.Status.String()),
		}
	}
	return api.PipelineDataSourceRefSyncResult{DataSourceRefs: refs}
}

// emptyAPIPipelineDataSourceRefSyncResult returns the required empty sync payload.
func emptyAPIPipelineDataSourceRefSyncResult() api.PipelineDataSourceRefSyncResult {
	return api.PipelineDataSourceRefSyncResult{
		DataSourceRefs: []api.PipelineDataSourceRefSyncItem{},
	}
}

func nullableStringSlug(value *string) *api.NullableSlug {
	if value == nil || *value == "" {
		return nil
	}
	ret := *value
	return &ret
}

func toAPIPipelineDraft(item *pipelinesvc.PipelineDraftDetail) (api.PipelineDraft, error) {
	if item == nil || item.Spec == nil {
		return api.PipelineDraft{}, xerror.Unexpected().Detail(
			"pipeline draft detail is incomplete",
		)
	}

	spec, err := pipelineSpecToAPI(item.Spec)
	if err != nil {
		return api.PipelineDraft{}, err
	}

	return api.PipelineDraft{
		PipelineSlug:          item.PipelineSlug.String(),
		InitiatingMember:      item.InitiatingMember.String(),
		BasedOnSpecHash:       item.BasedOnSpecHash,
		DraftState:            api.PipelineDraftDraftState(item.DraftState),
		DraftSpecHash:         item.DraftSpecHash,
		Repository:            publicGitRepositoryIdentity(item.Repository),
		ProposalSupported:     item.ProposalSupported,
		PublicationMode:       publicationModeToAPI(item.PublicationMode),
		ProviderActor:         item.ProviderActor,
		AuthoritySource:       item.AuthoritySource,
		BaseRef:               item.BaseRef,
		BaseCommitSha:         item.BaseCommitSHA,
		BranchName:            item.BranchName,
		BranchHeadSha:         item.BranchHeadSHA,
		ProposalProvider:      proposalProviderToAPI(item.ProposalProvider),
		ProposalId:            item.ProposalID,
		ProposalUrl:           item.ProposalURL,
		ProposalState:         proposalStateToAPI(item.ProposalState),
		ProposalIsStale:       item.ProposalIsStale,
		LastProposedDraftHash: item.LastProposedDraftHash,
		QueuedAt:              item.QueuedAt,
		ProposalUpdatedAt:     item.ProposalUpdatedAt,
		FailedAt:              item.FailedAt,
		FailureCode:           item.FailureCode,
		FailureMessage:        item.FailureMessage,
		Spec:                  spec,
		CreatedAt:             item.CreatedAt,
		UpdatedAt:             item.UpdatedAt,
	}, nil
}

func redactPipelineDraftDiagnostics(draft *api.PipelineDraft) {
	if draft == nil {
		return
	}
	draft.FailureMessage = nil
	draft.ProposalUrl = optionalString(dataSourceDisplayURL(ptr.Value(draft.ProposalUrl)))
}

func publicationModeToAPI(value *string) *api.PipelineDraftPublicationMode {
	if value == nil || strings.TrimSpace(*value) == "" {
		return nil
	}
	mode := api.PipelineDraftPublicationMode(strings.TrimSpace(*value))
	return &mode
}

func proposalProviderToAPI(value *string) *api.PipelineDraftProposalProvider {
	if value == nil || strings.TrimSpace(*value) == "" {
		return nil
	}
	provider := api.PipelineDraftProposalProvider(strings.TrimSpace(*value))
	return &provider
}

func proposalStateToAPI(value *string) *api.PipelineDraftProposalState {
	if value == nil || strings.TrimSpace(*value) == "" {
		return nil
	}
	state := api.PipelineDraftProposalState(strings.TrimSpace(*value))
	return &state
}

func toAPIPipelineDraftConflictResponse(err error) (api.PipelineDraftConflictResponse, bool) {
	var conflict *pipelinesvc.PipelineDraftConflictError
	if !xerror.As(err, &conflict) || conflict == nil {
		return api.PipelineDraftConflictResponse{}, false
	}

	response := api.PipelineDraftConflictResponse{
		CanOverwrite:         conflict.CanOverwrite,
		CurrentSpecHash:      conflict.CurrentSpecHash,
		DraftBasedOnSpecHash: conflict.DraftBasedOnSpecHash,
		DraftPreserved:       conflict.DraftPreserved,
		Error: api.Error{
			Code:    pipelinesvc.ErrPipelineDraftConflict.Code(),
			Message: pipelinesvc.ErrPipelineDraftConflict.Message(),
		},
		ExpectedSpecHash: conflict.ExpectedSpecHash,
		PipelineSlug:     conflict.PipelineSlug.String(),
	}
	if detailedError := xerror.PublicDetail(conflict); detailedError != "" {
		response.Error.DetailedError = &detailedError
	}

	return response, true
}

func toAPIPipelineVersionRef(item *pipelinesvc.PipelineVersionSummary) api.PipelineVersionRef {
	if item == nil {
		return api.PipelineVersionRef{}
	}

	return api.PipelineVersionRef{
		SpecHash:      item.SpecHash,
		ShortSpecHash: item.ShortSpecHash,
		PipelineSlug:  item.PipelineSlug.String(),
		GitCommitSha:  item.GitCommitSHA,
		CreatedAt:     item.CreatedAt,
	}
}

func toAPIPipelineVersion(item *pipelinesvc.PipelineVersionDetail) (api.PipelineVersion, error) {
	if item == nil || item.Summary == nil || item.Spec == nil {
		return api.PipelineVersion{}, xerror.Unexpected().With(
			xerror.Unexpected().Detail("pipeline version detail is incomplete"),
		)
	}

	spec, err := pipelineSpecToAPI(item.Spec)
	if err != nil {
		return api.PipelineVersion{}, err
	}

	return api.PipelineVersion{
		SpecHash:      item.Summary.SpecHash,
		ShortSpecHash: item.Summary.ShortSpecHash,
		PipelineSlug:  item.Summary.PipelineSlug.String(),
		GitCommitSha:  item.Summary.GitCommitSHA,
		CreatedAt:     item.Summary.CreatedAt,
		Spec:          spec,
	}, nil
}

func toAPIPipelineSpecFormatDiagnostics(
	diagnostics []pipelineformat.Diagnostic,
) []api.PipelineSpecFormatDiagnostic {
	out := make([]api.PipelineSpecFormatDiagnostic, 0, len(diagnostics))
	for _, diagnostic := range diagnostics {
		out = append(out, api.PipelineSpecFormatDiagnostic{
			Code:               api.PipelineSpecFormatDiagnosticCode(diagnostic.Code),
			Message:            diagnostic.Message,
			StepSlug:           diagnostic.StepSlug,
			ReferencedStepSlug: diagnostic.ReferencedStepSlug,
		})
	}
	return out
}

func pipelineSpecToAPI(spec *pipelinespec.Pipeline) (api.PipelineSpec, error) {
	data, err := json.Marshal(spec)
	if err != nil {
		return api.PipelineSpec{}, xerror.InvalidInput(xerror.JSON).With(err)
	}

	var out api.PipelineSpec
	if err := json.Unmarshal(data, &out); err != nil {
		return api.PipelineSpec{}, xerror.InvalidInput(xerror.JSON).With(err)
	}

	return out, nil
}

// rawPipelineSpecFromBody extracts the raw spec before generated API structs can
// drop unknown nested keys that the pipeline spec loader must reject.
func rawPipelineSpecFromBody(data []byte) (json.RawMessage, error) {
	var body map[string]json.RawMessage
	if err := json.Unmarshal(data, &body); err != nil {
		return nil, xerror.InvalidInput(xerror.JSON).With(err)
	}
	spec, ok := body["spec"]
	if !ok || len(spec) == 0 {
		return nil, xerror.InvalidInput(xerror.Pipeline).Detail("pipeline spec is required")
	}
	return spec, nil
}

// pipelineFromCreateBody loads a create request spec through the shared
// pipeline syntax and validation path.
func pipelineFromCreateBody(data []byte) (*pipelinespec.Pipeline, error) {
	spec, err := rawPipelineSpecFromBody(data)
	if err != nil {
		return nil, err
	}

	return loadPipelineFromRawSpec("pipeline.pipeline.json", spec)
}

// pipelineFromCreateBodyPermissive parses a create spec without strict validation.
// It is used in draft-save flows where incomplete specs must be accepted.
func pipelineFromCreateBodyPermissive(data []byte) (*pipelinespec.Pipeline, error) {
	spec, err := rawPipelineSpecFromBody(data)
	if err != nil {
		return nil, err
	}

	return decodePipelineFromRawSpec("pipeline.pipeline.json", spec)
}

// pipelineFromUpdateBody injects the route slug before loading an update request
// spec through the shared pipeline syntax and validation path.
func pipelineFromUpdateBody(data []byte, pipelineSlug slug.Slug) (*pipelinespec.Pipeline, error) {
	spec, err := rawUpdatePipelineSpecFromBody(data, pipelineSlug)
	if err != nil {
		return nil, err
	}

	return loadPipelineFromRawSpec(pipelineSlug.String()+".pipeline.json", spec)
}

// loadPipelineFromRawSpec maps low-level decode failures into client input
// errors while preserving existing validation xerrors from the shared loader.
func loadPipelineFromRawSpec(path string, data json.RawMessage) (*pipelinespec.Pipeline, error) {
	pipeline, err := pipelinevalidate.Load(path, data)
	if err == nil {
		return pipeline, nil
	}

	return nil, pipelineSpecInputError(err)
}

// decodePipelineFromRawSpec applies strict syntax decoding without semantic
// validation for API flows that intentionally accept incomplete draft specs.
func decodePipelineFromRawSpec(path string, data json.RawMessage) (*pipelinespec.Pipeline, error) {
	pipeline, err := pipelinespec.Load(path, data)
	if err == nil {
		return pipeline, nil
	}

	return nil, pipelineSpecInputError(err)
}

// pipelineSpecInputError preserves typed validation errors and maps parser
// failures from the shared spec loader to HTTP 400-compatible input errors.
func pipelineSpecInputError(err error) error {
	var xe *xerror.Error
	if xerror.As(err, &xe) {
		return err
	}
	return xerror.InvalidInput(xerror.Pipeline).With(err)
}

// pipelineFromUpdateBodyPermissive injects the route slug into an update request
// spec before permissive draft parsing.
func pipelineFromUpdateBodyPermissive(data []byte, pipelineSlug slug.Slug) (*pipelinespec.Pipeline, error) {
	spec, err := rawUpdatePipelineSpecFromBody(data, pipelineSlug)
	if err != nil {
		return nil, err
	}

	return decodePipelineFromRawSpec(pipelineSlug.String()+".pipeline.json", spec)
}

// rawUpdatePipelineSpecFromBody takes the pipeline identity only from the route.
// Apply the same rule to callers that bypass the HTTP schema validator.
func rawUpdatePipelineSpecFromBody(data []byte, pipelineSlug slug.Slug) (json.RawMessage, error) {
	spec, err := rawPipelineSpecFromBody(data)
	if err != nil {
		return nil, err
	}

	var object map[string]json.RawMessage
	if err := json.Unmarshal(spec, &object); err != nil {
		return nil, xerror.InvalidInput(xerror.JSON).With(err)
	}

	var metadata map[string]json.RawMessage
	if err := json.Unmarshal(object["metadata"], &metadata); err != nil || metadata == nil {
		return nil, xerror.InvalidInput(xerror.Pipeline).WithPublicDetail("Pipeline metadata is required.")
	}
	for key := range metadata {
		if strings.EqualFold(key, "slug") {
			return nil, xerror.InvalidInput(xerror.Pipeline).WithPublicDetail("Omit metadata.slug when updating a pipeline. The URL identifies the pipeline.")
		}
	}
	slugData, err := json.Marshal(pipelineSlug.String())
	if err != nil {
		return nil, xerror.InvalidInput(xerror.JSON).With(err)
	}
	metadata["slug"] = slugData

	metadataData, err := json.Marshal(metadata)
	if err != nil {
		return nil, xerror.InvalidInput(xerror.JSON).With(err)
	}
	object["metadata"] = metadataData

	out, err := json.Marshal(object)
	if err != nil {
		return nil, xerror.InvalidInput(xerror.JSON).With(err)
	}
	return out, nil
}

func optionalSinkReplayStrategy(value string) *api.PipelineRunStepInputSnapshotSinkReplayStrategy {
	if value == "" {
		return nil
	}
	converted := api.PipelineRunStepInputSnapshotSinkReplayStrategy(value)
	return &converted
}

func optionalSinkEffectState(value pipelinerun.SinkEffectState) *api.PipelineRunStepInputSnapshotSinkEffectState {
	if value == pipelinerun.SinkEffectStateUnknown {
		return nil
	}
	converted := api.PipelineRunStepInputSnapshotSinkEffectState(value.String())
	return &converted
}

// Delegated reads have already removed operation details. Use only the
// evidence that will appear in this response.
func sinkRecoveryHint(input pipelinerun.StepInputSnapshot) *string {
	if input.SinkDeliveryOutcome == "" {
		return nil
	}
	evidence := pipelineruntimevars.SinkRecoveryEvidence{
		Outcome:        input.SinkDeliveryOutcome,
		Strategy:       input.SinkReplayStrategy,
		EffectState:    input.SinkEffectState.String(),
		OperationType:  input.OperationType,
		SavedOperation: input.OperationRef != "",
		ParameterKeys:  input.ParameterKeys,
	}
	return new(evidence.Hint())
}

func optionalSinkDeliveryOutcome(value string) *api.PipelineRunStepInputSnapshotSinkDeliveryOutcome {
	if value == "" {
		return nil
	}
	converted := api.PipelineRunStepInputSnapshotSinkDeliveryOutcome(value)
	return &converted
}

type bootstrapPipelineCheckpointsBody struct {
	api.BootstrapPipelineCheckpointsRequest
	Input pipelineruntimevars.Input `json:"input"`
}

// BootstrapPipelineCheckpoints seeds initial runtime progress without executing a pipeline.
func (s *server) BootstrapPipelineCheckpoints(c fiber.Ctx, orgParam api.SlugParam, projectParam api.ProjectSlugParam, environmentParam api.EnvironmentSlugParam, pipelineParam api.PipelineSlugParam) error {
	org, project, environment, pipeline, err := parseDeploymentSlugs(orgParam, projectParam, environmentParam, pipelineParam)
	if err != nil {
		return err
	}
	if err := s.canOrg(c, org, model.Update, model.ResourcePipelines); err != nil {
		return err
	}
	var req bootstrapPipelineCheckpointsBody
	if err := c.Bind().Body(&req); err != nil {
		return apierror.InvalidRequestBody()
	}
	if err := s.bootstrapPipelineCheckpoints(c.Context(), pipelinesvc.ExecutionScope{
		Org: org, Project: project, Environment: environment, Pipeline: pipeline,
	}, req); err != nil {
		var apiErr *apierror.Error
		if xerror.As(err, &apiErr) {
			return err
		}
		return mapServiceErrorContext(c.Context(), err)
	}
	return c.SendStatus(fiber.StatusNoContent)
}

func (s *server) bootstrapPipelineCheckpoints(ctx context.Context, scope pipelinesvc.ExecutionScope, req bootstrapPipelineCheckpointsBody) error {
	request, err := slug.New(req.RequestSlug)
	if err != nil {
		return apierror.ValidationFailed("Invalid bootstrap request slug")
	}
	var confirmation *slug.Slug
	if err := protectedConfirmationFromNullableSlug(req.ProtectedEnvironmentConfirmation, &confirmation); err != nil {
		return apierror.ValidationFailed("Invalid protected environment confirmation")
	}
	seeds := make(map[slug.Slug]json.RawMessage, len(req.SourceSeeds))
	for name, seed := range req.SourceSeeds {
		step, err := slug.New(name)
		if err != nil {
			return apierror.ValidationFailed("Invalid bootstrap source step slug")
		}
		seeds[step] = seed
	}
	ctx = authorization.WithPipelineInputAuthorization(ctx, s.authorizationService, "bootstrapPipelineCheckpoints")
	return s.pipelinesService.BootstrapCheckpoints(ctx, scope.Org, scope.Project, scope.Environment, scope.Pipeline, request, confirmation, reqctx.AuditActor(ctx), req.Input, seeds)
}

func optionalCheckRevision(revision int64) *int64 {
	if revision == 0 {
		return nil
	}
	return &revision
}
