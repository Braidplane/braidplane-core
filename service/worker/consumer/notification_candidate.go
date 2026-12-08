package consumer

import (
	"context"

	"github.com/riverqueue/river"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/notificationsvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

type notificationCandidateService interface {
	CreateCandidate(context.Context, notificationsvc.CreateCandidateParams) (*notificationsvc.CreateCandidateResult, error)
}

func NewNotificationCandidateWorker(service notificationCandidateService) river.Worker[jobs.NotificationCandidateArgs] {
	if service == nil {
		panic("nil notification candidate service")
	}
	return &notificationCandidateWorker{service: service}
}

type notificationCandidateWorker struct {
	river.WorkerDefaults[jobs.NotificationCandidateArgs]
	service notificationCandidateService
}

func (w *notificationCandidateWorker) Work(ctx context.Context, job *river.Job[jobs.NotificationCandidateArgs]) error {
	args := job.Args
	if args.Candidate.RecordSlug == nil || args.Candidate.OrgSlug != args.OrganizationSlug || *args.Candidate.RecordSlug != args.ObservationSlug {
		return xerror.Wrapf("cancel notification candidate: %w", river.JobCancel(xerror.InvalidInput(xerror.Notification).Detail("notification candidate identity mismatch")))
	}
	if args.Delegated || args.DelegatedActor != nil || args.AllowSlack || args.AllowEmail {
		return notificationCandidateDisposition(authorization.ErrQueuedDelegationDenied)
	}
	_, err := w.service.CreateCandidate(ctx, args.Candidate)
	return notificationCandidateDisposition(err)
}

type DelegatedNotificationCandidateProcessor interface {
	ProcessQueuedCandidate(context.Context, int64, jobs.NotificationCandidateArgs) error
}

func NewDelegatedNotificationCandidateWorker(processor DelegatedNotificationCandidateProcessor) river.Worker[jobs.DelegatedNotificationCandidateArgs] {
	if processor == nil {
		panic("nil delegated notification candidate processor")
	}
	return &delegatedNotificationCandidateWorker{processor: processor}
}

type delegatedNotificationCandidateWorker struct {
	river.WorkerDefaults[jobs.DelegatedNotificationCandidateArgs]
	processor DelegatedNotificationCandidateProcessor
}

func (w *delegatedNotificationCandidateWorker) Work(ctx context.Context, job *river.Job[jobs.DelegatedNotificationCandidateArgs]) error {
	args := jobs.NotificationCandidateArgs(job.Args)
	if job.JobRow == nil || !args.Delegated || args.DelegatedActor == nil || args.AllowSlack || args.AllowEmail {
		return notificationCandidateDisposition(authorization.ErrQueuedDelegationDenied)
	}
	return notificationCandidateDisposition(w.processor.ProcessQueuedCandidate(ctx, job.ID, args))
}

func NewSlackNotificationCandidateWorker(processor DelegatedNotificationCandidateProcessor) river.Worker[jobs.SlackNotificationCandidateArgs] {
	if processor == nil {
		panic("nil Slack notification candidate processor")
	}
	return &slackNotificationCandidateWorker{processor: processor}
}

type slackNotificationCandidateWorker struct {
	river.WorkerDefaults[jobs.SlackNotificationCandidateArgs]
	processor DelegatedNotificationCandidateProcessor
}

func (w *slackNotificationCandidateWorker) Work(ctx context.Context, job *river.Job[jobs.SlackNotificationCandidateArgs]) error {
	args := jobs.NotificationCandidateArgs(job.Args)
	if job.JobRow == nil || !args.Delegated || args.DelegatedActor == nil || !args.AllowSlack || args.AllowEmail {
		return notificationCandidateDisposition(authorization.ErrQueuedDelegationDenied)
	}
	return notificationCandidateDisposition(w.processor.ProcessQueuedCandidate(ctx, job.ID, args))
}

func NewEmailNotificationCandidateWorker(processor DelegatedNotificationCandidateProcessor) river.Worker[jobs.EmailNotificationCandidateArgs] {
	if processor == nil {
		panic("nil email notification candidate processor")
	}
	return &emailNotificationCandidateWorker{processor: processor}
}

type emailNotificationCandidateWorker struct {
	river.WorkerDefaults[jobs.EmailNotificationCandidateArgs]
	processor DelegatedNotificationCandidateProcessor
}

func (w *emailNotificationCandidateWorker) Work(ctx context.Context, job *river.Job[jobs.EmailNotificationCandidateArgs]) error {
	args := jobs.NotificationCandidateArgs(job.Args)
	if job.JobRow == nil || !args.Delegated || args.DelegatedActor == nil || !args.AllowEmail {
		return notificationCandidateDisposition(authorization.ErrQueuedDelegationDenied)
	}
	return notificationCandidateDisposition(w.processor.ProcessQueuedCandidate(ctx, job.ID, args))
}

func notificationCandidateDisposition(err error) error {
	if xerror.Is(err, notificationsvc.ErrInvalidInput) || xerror.Is(err, authorization.ErrQueuedDelegationDenied) ||
		xerror.Is(err, authorization.ErrQueuedAuthorityLost) {
		return xerror.Wrapf("cancel notification candidate: %w", river.JobCancel(err))
	}
	return err
}
