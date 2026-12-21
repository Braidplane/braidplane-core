package consumer

import (
	"context"
	"log/slog"
	"time"

	"github.com/riverqueue/river"

	"github.com/Braidplane/braidplane-core/pkg/clock"
	"github.com/Braidplane/braidplane-core/pkg/logging"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/pipelineschedulesvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

type scheduleDispatchService interface {
	DispatchDueSchedules(ctx context.Context, now time.Time) (pipelineschedulesvc.DispatchResult, error)
}

type scheduleFireExecutionService interface {
	ExecuteClaimedScheduleFire(ctx context.Context, args jobs.PipelineScheduleFireExecutionArgs) error
}

// NewPipelineScheduleDispatchWorker creates the worker that hands periodic scans to the schedule service.
func NewPipelineScheduleDispatchWorker(
	service scheduleDispatchService,
	clk clock.Clock,
	logger *slog.Logger,
) river.Worker[jobs.PipelineScheduleDispatchArgs] {
	if service == nil {
		panic("nil scheduleDispatchService passed to NewPipelineScheduleDispatchWorker")
	}
	if clk == nil {
		clk = clock.New()
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &pipelineScheduleDispatchWorker{
		service: service,
		clock:   clk,
		logger:  logger,
	}
}

type pipelineScheduleDispatchWorker struct {
	river.WorkerDefaults[jobs.PipelineScheduleDispatchArgs]

	service scheduleDispatchService
	clock   clock.Clock
	logger  *slog.Logger
}

func (w *pipelineScheduleDispatchWorker) Work(
	ctx context.Context,
	_ *river.Job[jobs.PipelineScheduleDispatchArgs],
) error {
	result, err := w.service.DispatchDueSchedules(ctx, w.clock.Now().UTC())
	if err != nil {
		w.logger.ErrorContext(ctx, "pipeline schedule dispatch job failed", logging.ErrorAttr(err))
		return err
	}

	w.logger.InfoContext(
		ctx,
		"pipeline schedule dispatch job succeeded",
		slog.Int("scanned", result.Scanned),
		slog.Int("claimed", result.Claimed),
		slog.Int("enqueued", result.Enqueued),
		slog.Int("skipped_disabled", result.SkippedDisabled),
		slog.Int("skipped_invalid", result.SkippedInvalid),
		slog.Int("skipped_misfire", result.SkippedMisfire),
		slog.Int("already_claimed", result.AlreadyClaimed),
		slog.Int("preflights_enqueued", result.PreflightsEnqueued),
	)
	return nil
}

type SchedulePreflightExecutor interface {
	ExecuteSchedulePreflight(context.Context, jobs.PipelineSchedulePreflightArgs) (bool, error)
}

func NewPipelineSchedulePreflightWorker(service SchedulePreflightExecutor) river.Worker[jobs.PipelineSchedulePreflightArgs] {
	return &pipelineSchedulePreflightWorker{service: service}
}

type pipelineSchedulePreflightWorker struct {
	river.WorkerDefaults[jobs.PipelineSchedulePreflightArgs]
	service SchedulePreflightExecutor
}

func (w *pipelineSchedulePreflightWorker) Work(ctx context.Context, job *river.Job[jobs.PipelineSchedulePreflightArgs]) error {
	waiting, err := w.service.ExecuteSchedulePreflight(authorization.WithQueuedJobID(ctx, job.ID), job.Args)
	if xerror.Is(err, authorization.ErrQueuedDelegationDenied) {
		return cancelQueuedOperation(err)
	}
	if err != nil {
		return err
	}
	if waiting {
		return xerror.Wrapf("wait for scheduled preflight schema refresh: %w", river.JobSnooze(15*time.Second))
	}
	return nil
}

// NewPipelineScheduleFireExecutionWorker creates the worker that executes one claimed schedule fire.
func NewPipelineScheduleFireExecutionWorker(
	service scheduleFireExecutionService,
	logger *slog.Logger,
) river.Worker[jobs.PipelineScheduleFireExecutionArgs] {
	if service == nil {
		panic("nil scheduleFireExecutionService passed to NewPipelineScheduleFireExecutionWorker")
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &pipelineScheduleFireExecutionWorker{
		service: service,
		logger:  logger,
	}
}

type pipelineScheduleFireExecutionWorker struct {
	river.WorkerDefaults[jobs.PipelineScheduleFireExecutionArgs]

	service scheduleFireExecutionService
	logger  *slog.Logger
}

func (w *pipelineScheduleFireExecutionWorker) Work(
	ctx context.Context,
	job *river.Job[jobs.PipelineScheduleFireExecutionArgs],
) error {
	if job.JobRow != nil {
		job.Args.WorkerJobID = job.ID
	}
	if err := w.service.ExecuteClaimedScheduleFire(ctx, job.Args); err != nil {
		if xerror.Is(err, authorization.ErrQueuedDelegationDenied) {
			return cancelQueuedOperation(err)
		}
		if control := pipelineJobControl(err); control != nil {
			return control
		}
		w.logger.ErrorContext(ctx, "pipeline schedule fire execution job failed", logging.ErrorAttr(err))
		return err
	}

	w.logger.InfoContext(
		ctx,
		"pipeline schedule fire execution job succeeded",
		slog.String("organization_slug", job.Args.OrganizationSlug.String()),
		slog.String("project_slug", job.Args.ProjectSlug.String()),
		slog.String("environment_slug", job.Args.EnvironmentSlug.String()),
		slog.String("trigger_slug", job.Args.TriggerSlug.String()),
		slog.Int64("trigger_revision", job.Args.TriggerRevision),
		slog.Time("scheduled_fire_at", job.Args.ScheduledFireAt),
	)
	return nil
}
