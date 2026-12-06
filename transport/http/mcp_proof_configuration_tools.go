package http

import (
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

const mcpProofConfigurationsField = "configurations"

func (s *server) prepareMCPGetProofConfiguration(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path struct {
			Source string `json:"ds_slug"`
		} `json:"path"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	source, err := slug.New(args.Path.Source)
	if err != nil {
		return MCPInvocation{}, err
	}
	target := model.AuthorizationTarget{Kind: "datasources", Slug: source}
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceDataSources, Target: target,
		AdditionalChecks: []MCPAdditionalCheck{{Resource: model.ResourcePipelines}},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.getProofConfiguration(ctx, org, target.Slug)
		},
	}, nil
}

func (s *server) prepareMCPListProofConfigurations(_ json.RawMessage) (MCPInvocation, error) {
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceDataSources,
		AdditionalChecks: []MCPAdditionalCheck{{Resource: model.ResourcePipelines}},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			configurations, err := s.listProofConfigurations(ctx, org)
			return map[string][]api.DataSourceProofConfiguration{mcpProofConfigurationsField: configurations}, err
		},
	}, nil
}
