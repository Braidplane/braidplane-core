package http

import (
	"context"

	"github.com/gofiber/fiber/v3"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/odcs"
	"github.com/Braidplane/braidplane-core/pkg/ptr"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
)

func (s *server) PreviewPipelineDeployment(c fiber.Ctx, orgParam api.SlugParam, projectParam api.ProjectSlugParam, envParam api.EnvironmentSlugParam, pipelineParam api.PipelineSlugParam) error {
	c.Set(fiber.HeaderCacheControl, "no-store")
	org, project, environment, pipeline, err := parseDeploymentSlugs(orgParam, projectParam, envParam, pipelineParam)
	if err != nil {
		return err
	}
	target := model.AuthorizationTarget{Kind: "deployment_targets", Slug: pipeline, ProjectSlug: project, EnvironmentSlug: environment}
	if err := s.authorizeOrgTarget(c, org, model.Read, model.ResourcePipelines, target, false); err != nil {
		return err
	}
	if authorization.DelegatedSource(c.Context()) != "" {
		authored := model.AuthorizationTarget{Kind: "pipelines", Slug: pipeline, ProjectSlug: project}
		if err := s.authorizeOrgTargetFor(c, org, model.Read, model.ResourcePipelines, authored, false, "authored"); err != nil {
			return err
		}
	}
	var req api.PipelineDeploymentPreviewRequest
	if err := c.Bind().Body(&req); err != nil {
		return apierror.InvalidRequestBody()
	}
	result, err := s.previewDeployment(c.Context(), org, project, environment, pipeline, req, s.deploymentPreviewAccess(c, org))
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(result)
}

func (s *server) previewDeployment(ctx context.Context, org, project, environment, pipeline slug.Slug, req api.PipelineDeploymentPreviewRequest, access pipelinesvc.DeploymentPreviewAccess) (api.PipelineDeploymentPreview, error) {
	if authorization.DelegatedSource(ctx) != "" {
		ctx = authorization.WithPipelineInputAuthorization(ctx, s.authorizationService, "previewPipelineDeployment")
	}
	var proof *slug.Slug
	if req.ProofReceiptSlug != nil {
		parsed, err := slug.New(*req.ProofReceiptSlug)
		if err != nil {
			return api.PipelineDeploymentPreview{}, apierror.ValidationFailed("Invalid Proof receipt slug")
		}
		proof = &parsed
	}
	preview, err := s.pipelinesService.PreviewDeployment(ctx, org, project, environment, pipeline, pipelinesvc.DeployPipelineRequest{
		SpecHash: req.SpecHash, CompiledPlanDigest: req.CompiledPlanDigest, ResolutionDigest: req.ResolutionDigest,
		ResolutionInputs: deploymentResolutionInputs(req.ResolutionInputs), PreviewAccess: access, ProofReceiptSlug: proof,
		RefreshRuntimeInputAuthority: ptr.Value(req.RefreshRuntimeInputAuthority),
		ResolveCurrentRuntimeInputs:  ptr.Value(req.ResolveCurrentRuntimeInputs),
	})
	if err != nil {
		return api.PipelineDeploymentPreview{}, err
	}
	result := api.PipelineDeploymentPreview{
		CandidateSpecHash: preview.CandidateSpecHash, CurrentSpecHash: optionalAPIString(preview.CurrentSpecHash),
		DeploymentRevision: preview.DeploymentRevision, PreviewDigest: preview.Digest,
		CurrentTargetsStatus: api.PipelineDeploymentPreviewCurrentTargetsStatus(preview.CurrentTargetsStatus), ProofReceiptSlug: req.ProofReceiptSlug,
		CandidateTargets: make([]api.PipelineDeploymentTarget, 0, len(preview.Targets)),
		TargetChanges:    make([]api.PipelineDeploymentTargetChange, 0, len(preview.Changes)),
	}
	for _, target := range preview.Targets {
		result.CandidateTargets = append(result.CandidateTargets, toAPIDeploymentPreviewTarget(target))
	}
	for _, change := range preview.Changes {
		item := api.PipelineDeploymentTargetChange{Kind: api.PipelineDeploymentTargetChangeKind(change.Kind)}
		if change.Before != nil {
			item.Before = new(toAPIDeploymentPreviewTarget(*change.Before))
		}
		if change.After != nil {
			item.After = new(toAPIDeploymentPreviewTarget(*change.After))
		}
		result.TargetChanges = append(result.TargetChanges, item)
	}
	if len(preview.ReferenceExpansions) > 0 {
		expansions := make([]api.PipelineDeploymentReferenceExpansion, 0, len(preview.ReferenceExpansions))
		for _, expansion := range preview.ReferenceExpansions {
			item := api.PipelineDeploymentReferenceExpansion{
				ReferenceSlug: expansion.Slug.String(), AffectedBindings: expansion.AffectedBindings,
				CurrentCapabilities:              dataSourceRefCapabilitiesToAPI(expansion.CurrentCapabilities),
				RequiredCapabilities:             dataSourceRefCapabilitiesToAPI(expansion.Capabilities),
				ProtectedEnvironmentConfirmation: optionalAPIString(expansion.ProtectedEnvironment.String()),
			}
			if len(expansion.AdditionalProtectedEnvironments) != 0 {
				confirmations := make([]api.Slug, 0, len(expansion.AdditionalProtectedEnvironments))
				for _, environment := range expansion.AdditionalProtectedEnvironments {
					confirmations = append(confirmations, environment.String())
				}
				item.AdditionalProtectedEnvironmentConfirmations = &confirmations
			}
			expansions = append(expansions, item)
		}
		result.ReferenceExpansions = &expansions
	}
	return result, nil
}

func (s *server) deploymentPreviewAccess(c fiber.Ctx, org slug.Slug) pipelinesvc.DeploymentPreviewAccess {
	actor := authorization.Input{OrgSlug: &org, Source: s.authenticatedSource(c), Operation: routeOperation(c), Action: model.Read}
	if principal, ok := reqctx.GetAPIKeyPrincipal(c); ok {
		actor.APIKeySlug, actor.APIKeyRoleSlug = principal.Slug, principal.Role
	} else {
		actor.UserSlug = reqctx.GetUserSlug(c, s.sessionStore)
	}
	return s.deploymentPreviewAccessFor(actor)
}

func (s *server) deploymentPreviewAccessFor(actor authorization.Input) pipelinesvc.DeploymentPreviewAccess {
	return func(ctx context.Context, dataSource, operation slug.Slug, retained bool) error {
		input := actor
		input.Resource = model.ResourceDataSources
		input.Target = model.AuthorizationTarget{Kind: "datasources", Slug: dataSource}
		if operation != "" {
			input.Resource = model.ResourceQueries
			// A retained operation is executable material scoped to the bound source.
			// Its slug may have no live saved query on this source.
			if !retained {
				input.Target = model.AuthorizationTarget{Kind: "queries", Slug: operation, DataSourceSlug: dataSource}
			}
		}
		allowed, err := s.authorizationService.Can(ctx, input)
		if err != nil {
			return xerror.Unexpected().With(err)
		}
		if !allowed {
			return pipelinesvc.ErrDeploymentPreviewDenied
		}
		return nil
	}
}

func deploymentResolutionInputs(input *map[string]api.DeploymentResolutionInput) map[string]odcs.ResolutionValue {
	if input == nil {
		return nil
	}
	values := make(map[string]odcs.ResolutionValue, len(*input))
	for key, value := range *input {
		values[key] = odcs.ResolutionValue{Value: value.Value, Revision: value.Revision}
	}
	return values
}

func toAPIDeploymentPreviewTarget(target pipelinesvc.DeploymentPreviewTarget) api.PipelineDeploymentTarget {
	return api.PipelineDeploymentTarget{
		StepSlug: target.Step.String(), LogicalRef: optionalAPIString(target.LogicalRef.String()),
		DataSourceSlug: target.DataSource.String(), DataSourceType: target.DataSourceType,
		Role: api.PipelineDeploymentTargetRole(target.Role), OperationType: target.OperationType,
		OperationSlug: optionalAPIString(target.Operation.String()), OperationRevision: optionalAPIString(target.OperationRevision),
	}
}
