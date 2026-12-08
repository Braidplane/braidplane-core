package http

import (
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
)

func (s *server) prepareMCPReconcilePipelines(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[api.PipelineReconcileRequest, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	request, err := pipelineReconcileRequestToService(args.Body)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	invocation := path.read("projects", path.Project, func(ctx context.Context, org slug.Slug) (any, error) {
		input, err := mcpAuthorizedInput(ctx)
		if err != nil {
			return nil, err
		}
		if err := chargeMCPOrganizationAbuseControl(ctx, org.String(), "pipeline.git"); err != nil {
			return nil, err
		}
		authorizeRead := func(ctx context.Context, resource model.Resource, target model.AuthorizationTarget) error {
			read := input
			read.Action, read.Resource, read.Target = model.Read, resource, target
			_, err := s.authorizeRequest(ctx, read, false)
			return err
		}
		preflight := func(ctx context.Context) error {
			if s.environmentsService == nil || s.dataSourceRefsService == nil || s.queriesService == nil {
				return xerror.ExecutionUnavailable().Detail("reconciliation readiness is unavailable")
			}
			for _, resource := range []model.Resource{model.ResourcePipelines, model.ResourceEnvironments} {
				if err := authorizeRead(ctx, resource, input.Target); err != nil {
					return err
				}
			}
			return authorizeRead(ctx, model.ResourceDataSources, model.AuthorizationTarget{})
		}
		reader := s.readinessOperationReader(org, func(ctx context.Context, target model.AuthorizationTarget) error {
			return authorizeRead(ctx, model.ResourceQueries, target)
		})
		buildReport := func(ctx context.Context, result *pipelinesvc.ReconcilePipelinesResult) (mcpReconcileResult, error) {
			response := s.reconcilePipelineReport(ctx, org, path.Project, result, func() error { return preflight(ctx) }, reader)
			return boundMCPReconcileResult(response)
		}
		var captured *mcpReconcileResult
		request.CaptureResult = func(ctx context.Context, result *pipelinesvc.ReconcilePipelinesResult) error {
			bounded, err := buildReport(ctx, result)
			captured = &bounded
			return err
		}
		result, err := s.reconcilePipelineSource(ctx, org, path.Project, input.UserSlug, reqctx.AuditActor(ctx), request)
		if err != nil {
			return nil, err
		}
		if captured != nil {
			return *captured, nil
		}
		return buildReport(ctx, result)
	})
	invocation.Action = model.Update
	return invocation, nil
}

type mcpReconcileResult struct {
	api.PipelineReconcileResponse
	DetailsTruncated bool `json:"details_truncated"`
}

func boundMCPReconcileResult(result api.PipelineReconcileResponse) (mcpReconcileResult, error) {
	out := mcpReconcileResult{PipelineReconcileResponse: result}
	encoded, err := json.Marshal(out)
	if err == nil && len(encoded) > mcpMaxToolResultBytes {
		out.DetailsTruncated = true
		out.RequestedPipelineSlugs = []api.Slug{}
		out.Synced = []api.PipelineReconcileSyncedPipeline{}
		out.Deleted = []api.PipelineReconcileDeletedPipeline{}
		out.Skipped = []api.PipelineReconcileSkippedPipeline{}
		out.DriftResets = []api.PipelineReconcileDriftReset{}
		out.Failures = []api.PipelineReconcileFailure{}
	}
	return out, err
}
