package http

import (
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/proofconfigsvc"
)

const mcpProofConfigurationsField = "configurations"

func (s *server) prepareMCPGetProofConfiguration(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPProofConfiguration(raw, model.Read, s.getProofConfiguration)
}

func (s *server) prepareMCPDisableProofConfiguration(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPProofConfiguration(raw, model.Update, func(ctx context.Context, org, source slug.Slug) (api.DataSourceProofConfiguration, error) {
		return s.setProofConfiguration(ctx, org, source, reqctx.AuditActor(ctx), proofconfigsvc.Settings{})
	})
}

func prepareMCPProofConfiguration(raw json.RawMessage, action model.Action, execute func(context.Context, slug.Slug, slug.Slug) (api.DataSourceProofConfiguration, error)) (MCPInvocation, error) {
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
		Action: action, Resource: model.ResourceDataSources, Target: target,
		AdditionalChecks: []MCPAdditionalCheck{{Resource: model.ResourcePipelines}},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return execute(ctx, org, target.Slug)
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
