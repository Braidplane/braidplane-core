package consumer

import (
	"context"
	"log/slog"

	"github.com/riverqueue/river"

	"github.com/Braidplane/braidplane-core/pkg/logging"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"

	"github.com/Braidplane/braidplane-core/service/notificationsvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

// NotificationDeliveryService executes one notification dispatch.
type NotificationDeliveryService interface {
	DelegatedNotificationCandidateProcessor
	ValidationEmailProcessor
	CreateCandidate(context.Context, notificationsvc.CreateCandidateParams) (*notificationsvc.CreateCandidateResult, error)
	ProcessQueuedDelivery(context.Context, int64, jobs.NotificationDeliveryArgs) error
}

// NewNotificationDeliveryWorker creates the worker that executes queued notification delivery.
func NewNotificationDeliveryWorker(
	service NotificationDeliveryService,
	logger *slog.Logger,
) river.Worker[jobs.NotificationDeliveryArgs] {
	return newNotificationDeliveryWorker(service, logger)
}

func newNotificationDeliveryWorker(service NotificationDeliveryService, logger *slog.Logger) *notificationDeliveryWorker {
	if service == nil {
		panic("nil NotificationDeliveryService passed to NewNotificationDeliveryWorker")
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &notificationDeliveryWorker{
		service: service,
		logger:  logger,
	}
}

type notificationDeliveryWorker struct {
	river.WorkerDefaults[jobs.NotificationDeliveryArgs]

	service NotificationDeliveryService
	logger  *slog.Logger
}

// Work executes one queued notification dispatch and returns dependency errors so River can retry.
func (w *notificationDeliveryWorker) Work(
	ctx context.Context,
	job *river.Job[jobs.NotificationDeliveryArgs],
) error {
	args := job.Args
	if args.Delegated || args.ValidationSlack != nil {
		return notificationDeliveryJobDisposition(authorization.ErrQueuedDelegationDenied)
	}
	var jobID int64
	if job.JobRow != nil {
		jobID = job.ID
	}
	return w.process(ctx, jobID, args)
}

func NewDelegatedNotificationDeliveryWorker(service NotificationDeliveryService, logger *slog.Logger) river.Worker[jobs.DelegatedNotificationDeliveryArgs] {
	return &delegatedNotificationDeliveryWorker{worker: newNotificationDeliveryWorker(service, logger)}
}

type delegatedNotificationDeliveryWorker struct {
	river.WorkerDefaults[jobs.DelegatedNotificationDeliveryArgs]
	worker *notificationDeliveryWorker
}

func (w *delegatedNotificationDeliveryWorker) Work(ctx context.Context, job *river.Job[jobs.DelegatedNotificationDeliveryArgs]) error {
	args := jobs.NotificationDeliveryArgs(job.Args)
	if job.JobRow == nil || !args.Delegated || args.ValidationSlack == nil {
		return notificationDeliveryJobDisposition(authorization.ErrQueuedDelegationDenied)
	}
	return w.worker.process(ctx, job.ID, args)
}

func (w *notificationDeliveryWorker) process(ctx context.Context, jobID int64, args jobs.NotificationDeliveryArgs) error {
	w.logger.InfoContext(
		ctx,
		"notification delivery job started",
		slog.String("organization_slug", args.OrganizationSlug.String()),
		slog.String("record_slug", args.RecordSlug.String()),
		slog.String("destination_slug", args.DestinationSlug.String()),
		slog.String("alert_policy_slug", args.AlertPolicySlug.String()),
	)
	err := w.service.ProcessQueuedDelivery(ctx, jobID, args)
	if err != nil {
		if disposition := notificationDeliveryJobDisposition(err); disposition != nil {
			return disposition
		}
		w.logger.ErrorContext(ctx, "notification delivery job failed", logging.ErrorAttr(err))
		return err
	}

	w.logger.InfoContext(ctx, "notification delivery job succeeded")
	return nil
}

func notificationDeliveryJobDisposition(err error) error {
	if xerror.Is(err, authorization.ErrQueuedDelegationDenied) || xerror.Is(err, authorization.ErrQueuedAuthorityLost) {
		return xerror.Wrapf("cancel notification delivery: %w", river.JobCancel(err))
	}
	var deliveryErr *notificationsvc.DeliveryError
	if xerror.As(err, &deliveryErr) {
		if !deliveryErr.Retryable {
			return xerror.Wrapf("cancel notification delivery: %w", river.JobCancel(err))
		}
		if deliveryErr.RetryAfter > 0 {
			return xerror.Wrapf("snooze notification delivery: %w", river.JobSnooze(deliveryErr.RetryAfter))
		}
	}
	return nil
}
