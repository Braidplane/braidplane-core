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
