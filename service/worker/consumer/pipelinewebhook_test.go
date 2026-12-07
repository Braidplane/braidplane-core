package consumer

import (
	"context"
	"log/slog"
	"testing"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

type noopPipelineWebhookExecutor struct{}

func (noopPipelineWebhookExecutor) ExecuteDelivery(context.Context, jobs.PipelineWebhookDeliveryArgs) error {
	return nil
}

func TestNewPipelineWebhookDeliveryWorkerRejectsNilLogger(t *testing.T) {
	require.PanicsWithValue(t, "nil logger passed to NewPipelineWebhookDeliveryWorker", func() {
		NewPipelineWebhookDeliveryWorker(noopPipelineWebhookExecutor{}, nil)
	})
}

type recordPipelineWebhookDelivery func(context.Context, jobs.PipelineWebhookDeliveryArgs) error

func (record recordPipelineWebhookDelivery) ExecuteDelivery(ctx context.Context, args jobs.PipelineWebhookDeliveryArgs) error {
	return record(ctx, args)
}

func TestPipelineWebhookStandingQueueRequiresMatchingJob(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name        string
		job         *rivertype.JobRow
		args        jobs.PipelineWebhookDeliveryArgs
		wantExecute bool
	}{
		{"standing", &rivertype.JobRow{ID: 31, Queue: jobs.StandingWebhookDeliveryQueue}, jobs.PipelineWebhookDeliveryArgs{Standing: true}, true},
		{"native", &rivertype.JobRow{ID: 32, Queue: jobs.PipelineScheduleQueue}, jobs.PipelineWebhookDeliveryArgs{}, true},
		{"replay", &rivertype.JobRow{ID: 33, Queue: jobs.DelegatedWebhookReplayQueue}, jobs.PipelineWebhookDeliveryArgs{Delegated: true}, true},
		{"legacy replay", &rivertype.JobRow{ID: 34, Queue: jobs.LegacyDelegatedWebhookReplayQueue}, jobs.PipelineWebhookDeliveryArgs{Delegated: true}, true},
		{"standing on native queue", &rivertype.JobRow{ID: 35, Queue: jobs.PipelineScheduleQueue}, jobs.PipelineWebhookDeliveryArgs{Standing: true}, false},
		{"native on standing queue", &rivertype.JobRow{ID: 36, Queue: jobs.StandingWebhookDeliveryQueue}, jobs.PipelineWebhookDeliveryArgs{}, false},
		{"standing cleanup", &rivertype.JobRow{ID: 37, Queue: jobs.StandingWebhookDeliveryQueue}, jobs.PipelineWebhookDeliveryArgs{Standing: true, Cleanup: true}, false},
		{"standing replay", &rivertype.JobRow{ID: 38, Queue: jobs.StandingWebhookDeliveryQueue}, jobs.PipelineWebhookDeliveryArgs{Standing: true, Delegated: true}, false},
		{"unassigned standing", &rivertype.JobRow{Queue: jobs.StandingWebhookDeliveryQueue}, jobs.PipelineWebhookDeliveryArgs{Standing: true}, false},
		{"missing standing job", nil, jobs.PipelineWebhookDeliveryArgs{Standing: true}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			executed := false
			worker := NewPipelineWebhookDeliveryWorker(recordPipelineWebhookDelivery(func(ctx context.Context, args jobs.PipelineWebhookDeliveryArgs) error {
				executed = true
				require.NotNil(t, tt.job)
				require.Equal(t, tt.job.ID, args.WorkerJobID)
				require.Equal(t, tt.job.Queue, authorization.QueuedJobQueue(ctx))
				return nil
			}), slog.New(slog.DiscardHandler))

			err := worker.Work(t.Context(), &river.Job[jobs.PipelineWebhookDeliveryArgs]{JobRow: tt.job, Args: tt.args})
			if tt.wantExecute {
				require.NoError(t, err)
			} else {
				require.ErrorAs(t, err, new(*river.JobCancelError))
			}
			require.Equal(t, tt.wantExecute, executed)
		})
	}
}
