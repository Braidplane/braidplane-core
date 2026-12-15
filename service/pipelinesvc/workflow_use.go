package pipelinesvc

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	run "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	wa "github.com/Braidplane/braidplane-core/service/workflowapproval"
)

type (
	queuedWorkflowKey struct{}
	queuedWorkflow    struct{ pin *run.WorkflowUse }
)

// Pipeline sources here are environment-resolved. Legacy plans cannot
// establish the immutable operation and destination identity required for use.
func (s *service) bindWorkflow(ctx context.Context, t wa.Target, pipeline *spec.Pipeline, actor model.EventActor, source run.RunSourceSummary, version int64, resolution *string, hasInputs bool) (context.Context, *run.WorkflowUse, error) {
	queued, claimed := ctx.Value(queuedWorkflowKey{}).(queuedWorkflow)
	if s.dataSourceService == nil {
		return ctx, nil, nil
	}
	protected := false
	for _, step := range pipeline.Steps {
		if step.Query == nil || step.Query.ArtifactInput {
			continue
		}
		ds, err := s.dataSourceService.FindBySlug(ctx, t.Org, step.Query.DataSourceSlug)
		if err != nil {
			return ctx, nil, err
		}
		if ds == nil {
			return ctx, nil, xerror.Forbidden(xerror.Pipeline)
		}
		protected = protected || wa.Google(ds.Type)
	}
	if !protected && queued.pin == nil {
		return ctx, nil, nil
	}
	if protected && resolution != nil && !hasInputs && !claimed && source.Type == model.PipelineRunSourceTypeSchedule {
		return wa.BindSchedule(ctx, s.txm, t, actor, version, *resolution, source.Schedule)
	}
	if !protected || resolution == nil || hasInputs || claimed && queued.pin == nil || source.Type != model.PipelineRunSourceTypeManual && source.Type != model.PipelineRunSourceTypeAPI {
		return ctx, nil, xerror.Forbidden(xerror.Pipeline).Detail("unsupported workflow data use")
	}
	return wa.BindRun(ctx, s.txm, t, actor, version, *resolution, queued.pin, false)
}
