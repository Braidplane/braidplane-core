package http

import (
	"context"
	"encoding/json"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

type mcpPipelineRunStartReceipt struct {
	ProjectSlug     slug.Slug `json:"project_slug"`
	EnvironmentSlug slug.Slug `json:"environment_slug"`
	PipelineSlug    slug.Slug `json:"pipeline_slug"`
	RunSlug         string    `json:"run_slug"`
	Status          string    `json:"status"`
}

func (s *server) prepareMCPExecutePipeline(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[json.RawMessage, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	var req executePipelineBody
	if err := json.Unmarshal(args.Body, &req); err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return MCPInvocation{
		Action: model.Execute, Resource: model.ResourcePipelines,
		Target: model.AuthorizationTarget{Kind: "deployed_pipelines", ProjectSlug: path.Project, EnvironmentSlug: path.Environment, Slug: path.Pipeline},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			actor := reqctx.AuditActor(ctx)
			source := pipelinerun.RunSourceSummary{
				Type: model.PipelineRunSourceTypeAPI, Summary: "MCP run", Entrypoint: model.PipelineRunSourceEntrypointAPI,
				ActorType: actor.Type, ActorSlug: actor.Slug, RequestID: reqctx.GetRequestID(ctx), TraceID: traceIDFromContext(ctx),
				ParameterKeys: executePipelineSourceParameterKeys(args.Body, req.Input),
			}
			if err := authorizeBackfillPredecessors(req, path.executionScope(org), func(target model.AuthorizationTarget) error {
				input, err := mcpAuthorizedInput(ctx)
				if err != nil {
					return err
				}
				return (relatedReadAccess{server: s, input: input}).readBackfillRun(ctx, target)
			}); err != nil {
				return nil, err
			}
			admission, err := s.admitPipelineRun(ctx, org, req)
			if err != nil {
				return nil, err
			}
			if err := chargeMCPOrganizationAbuseControl(ctx, org.String(), "pipeline.run"); err != nil {
				return nil, err
			}
			run, err := s.startPipelineRun(ctx, path.executionScope(org), req, admission, actor, source)
			if err != nil {
				return nil, err
			}
			return mcpPipelineRunStartReceipt{
				ProjectSlug: path.Project, EnvironmentSlug: path.Environment, PipelineSlug: path.Pipeline,
				RunSlug: run.Metadata.RunSlug, Status: "accepted",
			}, nil
		},
	}, nil
}

func (s *server) prepareMCPBootstrapPipelineCheckpoints(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[bootstrapPipelineCheckpointsBody, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourcePipelines,
		Target: model.AuthorizationTarget{Kind: "deployed_pipelines", ProjectSlug: path.Project, EnvironmentSlug: path.Environment, Slug: path.Pipeline},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return struct{}{}, s.bootstrapPipelineCheckpoints(ctx, path.executionScope(org), args.Body)
		},
	}, nil
}
