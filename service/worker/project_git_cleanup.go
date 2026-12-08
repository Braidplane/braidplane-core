package worker

import (
	"context"
	"math"

	"github.com/riverqueue/river"

	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/projectssvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

type ProjectGitCleanupWorker struct {
	river.WorkerDefaults[jobs.ProjectGitCleanupArgs]
	Runner *projectssvc.ProjectGitCleanupRunner
}

func (w *ProjectGitCleanupWorker) Register(workers *river.Workers) error {
	if workers == nil || w.Runner == nil {
		return xerror.Unexpected().Detail("project Git cleanup worker dependencies are required")
	}
	if err := river.AddWorkerSafely(workers, w); err != nil {
		return xerror.Wrapf("register project Git cleanup worker: %w", err)
	}
	return nil
}

func (w *ProjectGitCleanupWorker) Work(ctx context.Context, job *river.Job[jobs.ProjectGitCleanupArgs]) error {
	if job == nil || job.JobRow == nil || job.Queue != jobs.DelegatedProjectGitCleanupQueue || !job.Args.Delegated ||
		job.AttemptedAt == nil || job.Attempt <= 0 || job.Attempt > math.MaxInt32 {
		return xerror.Wrapf("cancel project Git cleanup: %w", river.JobCancel(authorization.ErrQueuedDelegationDenied))
	}
	claim := authorization.DeletedProjectCleanupClaim{JobID: job.ID, Attempt: int32(job.Attempt), AttemptedAt: *job.AttemptedAt}
	err := w.Runner.Execute(ctx, claim, job.Args)
	if err == nil {
		return nil
	}
	switch {
	case xerror.Is(err, authorization.ErrQueuedAuthorityLost):
		return xerror.Wrapf("cancel project Git cleanup: %w", river.JobCancel(authorization.ErrQueuedAuthorityLost))
	case xerror.Is(err, authorization.ErrQueuedDelegationDenied):
		return xerror.Wrapf("cancel project Git cleanup: %w", river.JobCancel(authorization.ErrQueuedDelegationDenied))
	case xerror.Is(err, repostore.ErrGitCleanupConflict):
		return xerror.Wrapf("cancel project Git cleanup: %w", river.JobCancel(repostore.ErrGitCleanupConflict))
	case xerror.Is(err, writegate.ErrAcknowledgementUncertain):
		return xerror.Wrapf("cancel project Git cleanup: %w", river.JobCancel(writegate.ErrAcknowledgementUncertain))
	default:
		return xerror.ExecutionUnavailable().Detail("delegated project Git cleanup failed").With(err)
	}
}
