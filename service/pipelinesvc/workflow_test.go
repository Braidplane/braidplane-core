package pipelinesvc

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	run "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	spec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	repo "github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/service/workflowuse"
)

func TestGoogleWorkflowDelivery(t *testing.T) {
	for _, provider := range []string{spec.OperationTypeGoogleWorkspace, spec.OperationTypeBigQuery} {
		t.Run(provider, func(t *testing.T) {
			target := repo.WorkflowTarget{Org: "example", Project: "sales", Environment: "prod", Pipeline: "weekly", Resolution: "synthetic"}
			state := repo.WorkflowState{Schedules: []byte(`[{"trigger":"weekly","revision":2,"cron":"0 9 * * MON","timezone":"UTC"}]`), Settings: []byte("{}"), Revision: 3}
			source := run.RunSourceSummary{Type: model.PipelineRunSourceTypeSchedule, Schedule: &run.RunSourceScheduleSummary{TriggerSlug: "weekly", TriggerRevision: 2, Cron: "0 9 * * MON", Timezone: "UTC"}}
			require.True(t, scheduleMatches(source, state.Schedules))
			source.Schedule.TriggerRevision++
			require.False(t, scheduleMatches(source, state.Schedules))
			p := &spec.Pipeline{Steps: []spec.Step{
				{Kind: "query", Slug: "orders", Query: &spec.QueryRef{OperationType: provider, DataSourceSlug: "source"}},
				{Kind: "transform", Slug: "totals", Transform: &spec.TransformSpec{SQL: "SELECT SUM(amount) FROM orders"}},
				{Kind: "sink", Slug: "publish", Sink: &spec.SinkSpec{OperationType: spec.OperationTypeSQL, DataSourceSlug: "warehouse", OperationRef: "write-totals"}},
			}}
			scope, err := pipelineScope(target, state, p)
			require.NoError(t, err)
			require.Contains(t, scope.Destination, "warehouse")
			require.Contains(t, scope.Outputs, "transform totals")
			now := time.Now().UTC()
			decision := workflowuse.Decision{Scope: scope, Author: "admin", Notice: workflowuse.NoticeVersion, ApprovedAt: now, ExpiresAt: now.Add(time.Hour)}
			stamp := decision.Digest()
			ctx := workflowuse.WithGuard(t.Context(), workflowuse.Guard{Digest: stamp, Recheck: func(context.Context) error {
				current, err := pipelineScope(target, state, p)
				if err != nil {
					return err
				}
				return decision.Current(current, now, stamp)
			}})
			require.NoError(t, workflowuse.Check(ctx))
			p.Steps[2].Sink.DataSourceSlug = "other"
			require.ErrorIs(t, workflowuse.Check(ctx), workflowuse.ErrDenied)
			p.Steps[2].Sink.DataSourceSlug = "warehouse"
			state.Schedules = []byte("[]")
			require.ErrorIs(t, workflowuse.Check(ctx), workflowuse.ErrDenied)
			state.Schedules = []byte(`[{"trigger":"weekly","revision":2,"cron":"0 9 * * MON","timezone":"UTC"}]`)
			require.NoError(t, workflowuse.Check(ctx))
			decision.Withdrawn = true
			require.ErrorIs(t, workflowuse.Check(ctx), workflowuse.ErrDenied)
		})
	}
}
