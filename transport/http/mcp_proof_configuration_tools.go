package http

import (
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

const mcpProofConfigurationsField = "configurations"

func (s *server) prepareMCPGetProofConfiguration(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPProofConfiguration(raw, model.Read, s.getProofConfiguration)
}

type mcpProofDisableReceipt struct {
	DataSourceSlug slug.Slug `json:"data_source_slug"`
	Enabled        bool      `json:"enabled"`
	PublishChecks  bool      `json:"publish_checks"`
}

func (s *server) prepareMCPDisableProofConfiguration(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPProofConfiguration(raw, model.Update, func(ctx context.Context, org, source slug.Slug) (mcpProofDisableReceipt, error) {
		if err := s.proofConfigurationService.Disable(ctx, org, source, reqctx.AuditActor(ctx)); err != nil {
			return mcpProofDisableReceipt{}, err
		}
		return mcpProofDisableReceipt{DataSourceSlug: source}, nil
	})
}

func (s *server) prepareMCPEnableProofConfiguration(raw json.RawMessage) (MCPInvocation, error) {
	target, err := mcpDataSourceTarget(raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	var args struct {
		Body api.DataSourceProofActivation `json:"body"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	settings, err := proofActivationSettings(args.Body)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceDataSources, Target: target,
		AdditionalChecks: proofActivationChecks(target, settings.Targets),
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.enableProofActivation(ctx, org, target.Slug, settings)
		},
	}, nil
}

func prepareMCPProofConfiguration[Result any](raw json.RawMessage, action model.Action, execute func(context.Context, slug.Slug, slug.Slug) (Result, error)) (MCPInvocation, error) {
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
