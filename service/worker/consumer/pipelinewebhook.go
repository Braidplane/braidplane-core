package consumer

import (
	"context"
	"log/slog"

	"github.com/riverqueue/river"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

type pipelineWebhookExecutor interface {
	ExecuteDelivery(context.Context, jobs.PipelineWebhookDeliveryArgs) error
}

func NewPipelineWebhookDeliveryWorker(service pipelineWebhookExecutor, logger *slog.Logger) river.Worker[jobs.PipelineWebhookDeliveryArgs] {
	if service == nil {
		panic("nil pipelineWebhookExecutor passed to NewPipelineWebhookDeliveryWorker")
	}
	if logger == nil {
		panic("nil logger passed to NewPipelineWebhookDeliveryWorker")
	}
	return &pipelineWebhookDeliveryWorker{service: service, logger: logger}
}

type pipelineWebhookDeliveryWorker struct {
	river.WorkerDefaults[jobs.PipelineWebhookDeliveryArgs]
	service pipelineWebhookExecutor
	logger  *slog.Logger
}

func (w *pipelineWebhookDeliveryWorker) Work(ctx context.Context, job *river.Job[jobs.PipelineWebhookDeliveryArgs]) error {
	standingQueue := job.JobRow != nil && job.Queue == jobs.StandingWebhookDeliveryQueue
	if job.Args.Standing != standingQueue ||
		(standingQueue && (job.ID <= 0 || job.Args.Delegated || job.Args.Cleanup)) {
		return cancelQueuedOperation(authorization.ErrQueuedDelegationDenied)
	}
	if job.JobRow != nil {
		if (job.Queue == jobs.DelegatedWebhookReplayQueue || job.Queue == jobs.LegacyDelegatedWebhookReplayQueue) && !job.Args.Delegated {
			return cancelQueuedOperation(authorization.ErrQueuedDelegationDenied)
		}
		job.Args.WorkerJobID = job.ID
		ctx = authorization.WithQueuedJobQueue(ctx, job.Queue)
	}
	if err := w.service.ExecuteDelivery(ctx, job.Args); err != nil {
		if xerror.Is(err, authorization.ErrQueuedDelegationDenied) || xerror.Is(err, authorization.ErrQueuedAuthorityLost) {
			return cancelQueuedOperation(err)
		}
		if control := pipelineJobControl(err); control != nil {
			return control
		}
		return err
	}
	w.logger.InfoContext(ctx, "pipeline webhook delivery dispatched", slog.String("delivery_id", job.Args.DeliveryID))
	return nil
}
