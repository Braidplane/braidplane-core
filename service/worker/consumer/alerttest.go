package consumer

import (
	"context"

	"github.com/riverqueue/river"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/notificationsvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

type DelegatedAlertTester interface {
	DeliverDelegatedAlertTest(context.Context, int64, jobs.AlertTestArgs, func(context.Context, model.NotificationEmailRecipient, model.NotificationEmail) error) error
}

type alertTestWorker struct {
	river.WorkerDefaults[jobs.AlertTestArgs]
	tester DelegatedAlertTester
	send   func(context.Context, model.NotificationEmailRecipient, model.NotificationEmail) error
}

func NewAlertTestWorker(tester DelegatedAlertTester, send func(context.Context, model.NotificationEmailRecipient, model.NotificationEmail) error) river.Worker[jobs.AlertTestArgs] {
	return &alertTestWorker{tester: tester, send: send}
}

func (w *alertTestWorker) Work(ctx context.Context, job *river.Job[jobs.AlertTestArgs]) error {
	if job.JobRow == nil || job.Queue != jobs.DelegatedAlertTestQueue || job.Attempt != 1 || job.MaxAttempts != 1 {
		return cancelQueuedOperation(authorization.ErrQueuedDelegationDenied)
	}
	err := w.tester.DeliverDelegatedAlertTest(ctx, job.ID, job.Args, w.send)
	if xerror.Is(err, notificationsvc.ErrAlertTestResultUnverified) {
		return xerror.Wrapf("cancel unverified alert test result: %w", river.JobCancel(err))
	}
	if xerror.Is(err, authorization.ErrQueuedDelegationDenied) || xerror.Is(err, authorization.ErrQueuedAuthorityLost) {
		return cancelQueuedOperation(err)
	}
	if disposition := notificationDeliveryJobDisposition(err); disposition != nil {
		return disposition
	}
	return err
}
