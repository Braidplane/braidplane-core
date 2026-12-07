package http

import (
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
)

func mcpValidationPrincipal(ctx context.Context) (pipelinesvc.ValidationHistoryPrincipal, error) {
	input, err := mcpAuthorizedInput(ctx)
	if err != nil {
		return pipelinesvc.ValidationHistoryPrincipal{}, err
	}
	return pipelinesvc.ValidationHistoryPrincipal{
		Source: input.Source, UserSlug: input.UserSlug, APIKeySlug: input.APIKeySlug, APIKeyOrgSlug: *input.OrgSlug,
	}, nil
}

func (s *server) prepareMCPValidatePipeline(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[json.RawMessage, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	invocation := path.read("project_environments", "", func(ctx context.Context, org slug.Slug) (any, error) {
		principal, err := mcpValidationPrincipal(ctx)
		if err != nil {
			return nil, err
		}
		if _, err := s.projectsService.GetProject(ctx, org, path.Project); err != nil {
			return nil, err
		}
		candidate, err := pipelineFromCreateBodyPermissive(args.Body)
		if err != nil {
			return nil, err
		}
		result, validationSlug, err := s.validatePipelineCandidate(ctx, org, path.Project, path.Environment, principal, candidate)
		if err != nil {
			return nil, err
		}
		return boundMCPValidationResult(result, validationSlug)
	})
	invocation.CheckWriteAdmission = true
	return invocation, nil
}

type mcpValidationResult struct {
	api.PipelineValidationResponse

	DetailsTruncated     bool      `json:"details_truncated,omitempty"`
	ImpactReportSlug     slug.Slug `json:"impact_report_slug,omitempty"`
	ValidationResultSlug slug.Slug `json:"validation_result_slug,omitempty"`
}

func boundMCPValidationResult(result *pipelinesvc.PipelineValidationResult, validationSlug slug.Slug) (mcpValidationResult, error) {
	out := mcpValidationResult{PipelineValidationResponse: toAPIPipelineValidationResponse(result)}
	encoded, err := json.Marshal(out)
	if err != nil || len(encoded) <= mcpMaxToolResultBytes {
		return out, err
	}
	out.DetailsTruncated = true
	out.ValidationResultSlug = validationSlug
	out.Diagnostics = []api.PipelineValidationDiagnostic{}
	out.DataSourceRefSync = emptyAPIPipelineDataSourceRefSyncResult()
	if out.ImpactReport != nil {
		out.ImpactReportSlug = result.ImpactReport.Slug
		out.ImpactReport.Changes = []api.DriftImpactChange{}
		out.ImpactReport.Impacts = []api.DriftImpactImpact{}
		out.ImpactReport.Summary = ""
	}
	return out, nil
}

func (s *server) prepareMCPListPipelineValidationResults(raw json.RawMessage) (MCPInvocation, error) {
	type query struct {
		api.ListPipelineValidationResultsParams
		Limit *mcpPageLimit `json:"limit"`
	}
	args, err := parseMCPPipelineArgs[struct{}, query](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	args.Query.ListPipelineValidationResultsParams.Limit = (*api.LimitParam)(args.Query.Limit)
	path := args.Path
	invocation := path.read("project_environments", "", func(ctx context.Context, org slug.Slug) (any, error) {
		principal, err := mcpValidationPrincipal(ctx)
		if err != nil {
			return nil, err
		}
		return s.listPipelineValidationHistory(ctx, org, path.Project, path.Environment, principal, args.Query.ListPipelineValidationResultsParams)
	})
	invocation.AdditionalChecks = []MCPAdditionalCheck{{Resource: model.ResourceDataSources}}
	return invocation, nil
}

func (s *server) prepareMCPRevalidatePipeline(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[struct{}, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourcePipelines,
		Target:           model.AuthorizationTarget{Kind: "deployment_targets", Slug: path.Pipeline, ProjectSlug: path.Project, EnvironmentSlug: path.Environment},
		AdditionalChecks: []MCPAdditionalCheck{{Action: model.Read, Resource: model.ResourceDataSources}},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			principal, err := mcpValidationPrincipal(ctx)
			if err != nil {
				return nil, err
			}
			return s.revalidatePipeline(ctx, path.executionScope(org), principal)
		},
	}, nil
}

func (s *server) prepareMCPGetPipelineValidationResult(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[struct{}, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	invocation := path.read("pipeline_validation_results", path.Validation, func(ctx context.Context, org slug.Slug) (any, error) {
		principal, err := mcpValidationPrincipal(ctx)
		if err != nil {
			return nil, err
		}
		return s.getPipelineValidationHistory(ctx, org, path.Project, path.Environment, path.Validation, principal)
	})
	invocation.AdditionalChecks = []MCPAdditionalCheck{{Resource: model.ResourceDataSources}}
	return invocation, nil
}
