package http

import (
	"context"
	"encoding/json"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

func (s *server) prepareMCPReadiness(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[struct{}, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	projectTarget := model.AuthorizationTarget{Kind: "projects", ProjectSlug: path.Project, Slug: path.Project}
	target := projectTarget
	if path.Pipeline != "" {
		target.Kind, target.Slug = "pipelines", path.Pipeline
	}
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourcePipelines, Target: target,
		AdditionalChecks: []MCPAdditionalCheck{
			{Resource: model.ResourceEnvironments, Target: projectTarget},
			{Resource: model.ResourceDataSources},
		},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			input, err := mcpAuthorizedInput(ctx)
			if err != nil {
				return nil, err
			}
			reader := s.readinessOperationReader(org, func(ctx context.Context, target model.AuthorizationTarget) error {
				check := input
				check.Resource, check.Target = model.ResourceQueries, target
				_, err := s.authorizeRequest(ctx, check, false)
				return err
			})
			return s.loadReadiness(ctx, org, path.Project, path.Pipeline, reader)
		},
	}, nil
}
