package consumer

import (
	"context"
	"log/slog"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	"github.com/riverqueue/river"
)

type ProofPublicationProcessor interface {
	RefreshQueuedProofPublication(context.Context, int64, jobs.ProofPublicationArgs) (bool, error)
}

type proofPublicationWorker struct {
	river.WorkerDefaults[jobs.ProofPublicationArgs]
	processor ProofPublicationProcessor
	logger    *slog.Logger
}

func NewProofPublicationWorker(processor ProofPublicationProcessor, logger *slog.Logger) (river.Worker[jobs.ProofPublicationArgs], error) {
	if processor == nil || logger == nil {
		return nil, xerror.Unexpected().Detail("Proof publication worker dependencies are required")
	}
	return &proofPublicationWorker{processor: processor, logger: logger}, nil
}

func (w *proofPublicationWorker) Work(ctx context.Context, job *river.Job[jobs.ProofPublicationArgs]) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	a := job.Args
	expectedQueue := jobs.PipelineGitQueue
	if a.Delegated {
		expectedQueue = jobs.DelegatedProofPublicationQueue
	}
	if job.JobRow == nil || job.Queue != expectedQueue {
		return cancelQueuedOperation(authorization.ErrQueuedDelegationDenied)
	}
	again, err := w.processor.RefreshQueuedProofPublication(ctx, job.ID, a)
	if xerror.Is(err, authorization.ErrQueuedDelegationDenied) || xerror.Is(err, authorization.ErrQueuedAuthorityLost) {
		return cancelQueuedOperation(err)
	}
	if err != nil {
		// Provider and database diagnostics must not enter durable queue errors or logs.
		w.logger.WarnContext(ctx, "Proof check publication unavailable")
		return xerror.Wrapf("retry Proof publication: %w", river.JobSnooze(time.Minute))
	}
	if again {
		// ponytail: poll retained receipts once per minute; batch reconciliation if volume grows.
		return xerror.Wrapf("refresh Proof publication: %w", river.JobSnooze(time.Minute))
	}
	return nil
}
