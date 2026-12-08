package notificationsvc

import (
	"context"
	"encoding/json"
	"net/textproto"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/executiondelivery"
	"github.com/Braidplane/braidplane-core/pkg/queue"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	reponotifications "github.com/Braidplane/braidplane-core/postgres/notifications"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

func (s *service) enqueueValidationEmailRecipients(ctx context.Context, tx postgres.DBTX, producer delegatedValidationEmailProducer,
	params NotificationDeliveryJobParams, source jobs.ValidationAlertDelivery, destination *reponotifications.AlertDestination,
	authority authorization.QueuedChildAuthorization,
) (queue.QueuedJob, error) {
	recipients, err := parseNotificationEmailRecipients(destination.NonSecretConfig)
	if err != nil {
		return queue.QueuedJob{}, err
	}
	var first queue.QueuedJob
	for index := range recipients {
		attempt, err := newAlertDeliveryAttemptSlug()
		if err != nil {
			return queue.QueuedJob{}, err
		}
		args := jobs.EmailSendArgs{
			Type: jobs.EmailTypeNotification, Delegated: true, OrganizationSlug: params.OrgSlug, AlertDeliveryAttemptSlug: attempt,
			ValidationEmail: &jobs.ValidationEmailDelivery{
				ValidationAlertDelivery: source, RecordSlug: params.RecordSlug, DestinationSlug: params.DestinationSlug,
				AlertPolicySlug: params.AlertPolicySlug, RecipientIndex: index,
			},
		}
		queued, err := producer.EnqueueDelegatedValidationEmail(ctx, tx, args)
		if err != nil {
			return queue.QueuedJob{}, err
		}
		if err := authority.Bind(ctx, queued.ID, args); err != nil {
			return queue.QueuedJob{}, err
		}
		if _, err := s.repo.CreateAlertDeliveryAttempt(ctx, tx, reponotifications.CreateAlertDeliveryAttemptParams{
			OrgSlug: params.OrgSlug, Slug: attempt, NotificationRecordSlug: params.RecordSlug,
			AlertPolicySlug: params.AlertPolicySlug, DestinationSlug: params.DestinationSlug,
			DestinationType: model.AlertDestinationTypeEmail, Status: model.AlertDeliveryAttemptStatusQueued, ProviderAttempt: 1,
			JobKind: queued.Kind, JobQueue: queued.Queue, JobState: queued.State,
			ProviderResponseMetadata: json.RawMessage(`{}`), QueuedAt: s.clk.Now().UTC(),
		}); err != nil {
			return queue.QueuedJob{}, err
		}
		if first.ID == 0 {
			first = queued
		}
	}
	return first, nil
}

// ProcessQueuedValidationEmail handles delegated email without falling back to an unpinned send.
func (s *service) ProcessQueuedValidationEmail(ctx context.Context, jobID int64, args jobs.EmailSendArgs,
	send func(context.Context, model.NotificationEmailRecipient, model.NotificationEmail) error,
) error {
	if !args.Delegated && args.ValidationEmail == nil {
		return authorization.RunQueuedOperation(ctx, s.txm, jobID, false, authorization.Input{}, args, func(context.Context) error { return nil })
	}
	source := args.ValidationEmail
	if !args.Delegated || source == nil || args.Type != jobs.EmailTypeNotification || args.OrganizationSlug == "" ||
		args.AlertDeliveryAttemptSlug == "" || jobID <= 0 || source.RecipientIndex < 0 ||
		source.RecordSlug == "" || source.DestinationSlug == "" || source.AlertPolicySlug == "" ||
		source.ProjectSlug == "" || source.EnvironmentSlug == "" || source.PipelineSlug == "" || source.ValidationSlug == "" ||
		source.ObservedAt.IsZero() || source.DestinationDigest == "" || source.PolicyRevision <= 0 || source.ObservationDigest == "" {
		return authorization.ErrQueuedDelegationDenied
	}
	params := NotificationDeliveryJobParams{
		OrgSlug: args.OrganizationSlug, RecordSlug: source.RecordSlug, DestinationSlug: source.DestinationSlug, AlertPolicySlug: source.AlertPolicySlug,
	}
	input, reads := validationExternalAuthority(params, source.ValidationAlertDelivery, authorization.OperationDeliverValidationEmailNotification)
	var recipient model.NotificationEmailRecipient
	var notification model.NotificationEmail
	var claim reponotifications.ConnectionDeliveryClaim
	load := func(ctx context.Context, loaded func(context.Context, postgres.DBTX, model.NotificationEmailRecipient, model.NotificationEmail) error) error {
		return authorization.RunQueuedOperation(postgres.WithoutTransaction(ctx), s.txm, jobID, true, input, args,
			func(ctx context.Context) error {
				return s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
					work, destination, err := s.loadValidationDestination(ctx, tx, params, source.ValidationAlertDelivery, model.AlertDestinationTypeEmail)
					if err != nil {
						return err
					}
					recipients, err := parseNotificationEmailRecipients(destination.NonSecretConfig)
					if err != nil || source.RecipientIndex >= len(recipients) {
						return authorization.ErrQueuedAuthorityLost.With(err)
					}
					return loaded(ctx, tx, recipients[source.RecipientIndex], notificationEmailFromWork(work))
				})
			}, reads...)
	}
	err := load(ctx, func(ctx context.Context, tx postgres.DBTX, pinned model.NotificationEmailRecipient, content model.NotificationEmail) error {
		recipient, notification = pinned, content
		var err error
		now := s.clk.Now().UTC()
		claim, err = reponotifications.ClaimValidationEmailDelivery(ctx, tx, reponotifications.ClaimConnectionDeliveryParams{
			OrgSlug: params.OrgSlug, RecordSlug: params.RecordSlug, AlertPolicySlug: params.AlertPolicySlug,
			DestinationSlug: params.DestinationSlug, AttemptSlug: args.AlertDeliveryAttemptSlug, Now: now, LeaseUntil: now.Add(time.Minute),
		})
		if xerror.Is(err, reponotifications.ErrDeliveryNotFound) {
			return authorization.ErrQueuedAuthorityLost
		}
		return err
	})
	now := s.clk.Now().UTC()
	if xerror.Is(err, authorization.ErrQueuedAuthorityLost) {
		activeLease, recordErr := postgres.InTx(ctx, s.txm, func(ctx context.Context, tx postgres.DBTX) (*time.Time, error) {
			return reponotifications.ReconcileRefusedValidationEmail(ctx, tx, jobID, now)
		})
		if recordErr != nil {
			return recordErr
		}
		if activeLease != nil {
			return &DeliveryError{
				Category: "delivery_pending", Message: "Email delivery is waiting for its active sender",
				Retryable: true, RetryAfter: max(time.Second, activeLease.Sub(now)),
			}
		}
	}
	if err != nil {
		return err
	}
	if claim.Status == model.AlertDeliveryAttemptStatusSent || claim.JobState == "cancelled" {
		return nil
	}
	if !claim.Acquired {
		if claim.JobState == "running" && (claim.LeaseUntil == nil || !now.Before(*claim.LeaseUntil)) {
			return s.finishNotificationClaim(ctx, params.OrgSlug, model.AlertDestinationTypeEmail, claim, validationEmailUnverified())
		}
		delay := time.Second
		for _, deadline := range []*time.Time{claim.LeaseUntil, claim.RetryAfterAt} {
			if deadline != nil {
				delay = max(delay, deadline.Sub(now))
			}
		}
		return &DeliveryError{Category: "delivery_pending", Message: "Email delivery is waiting for its next attempt", Retryable: true, RetryAfter: delay}
	}
	ctx = providercall.WithCheck(ctx, func(ctx context.Context) error {
		if claim.LeaseUntil == nil || !s.clk.Now().Before(*claim.LeaseUntil) {
			return authorization.ErrQueuedAuthorityLost
		}
		return load(ctx, func(context.Context, postgres.DBTX, model.NotificationEmailRecipient, model.NotificationEmail) error {
			return nil
		})
	})
	var deliveryErr error
	if claim.ProviderAttempt > 10 {
		deliveryErr = &DeliveryError{Category: "retry_exhausted", Message: "Notification delivery retry limit reached"}
	} else {
		deliveryErr = classifyValidationEmailDelivery(send(ctx, recipient, notification))
	}
	return s.finishNotificationClaim(ctx, params.OrgSlug, model.AlertDestinationTypeEmail, claim, deliveryErr)
}

func classifyValidationEmailDelivery(err error) error {
	if err == nil {
		return nil
	}
	if xerror.Is(err, authorization.ErrQueuedAuthorityLost) || xerror.Is(err, authorization.ErrQueuedDelegationDenied) {
		return &DeliveryError{Category: "authorization_lost", Message: "Delegated email delivery was refused before dispatch"}
	}
	var reply *textproto.Error
	if xerror.As(err, &reply) {
		switch reply.Code / 100 {
		case 4:
			return &DeliveryError{Category: "smtp_rejected", Message: "SMTP temporarily refused delivery", Retryable: true}
		case 5:
			return &DeliveryError{Category: "smtp_rejected", Message: "SMTP refused delivery"}
		}
	}
	if executiondelivery.IsNotExecuted(err) {
		return &DeliveryError{Category: "dependency_unavailable", Message: "An email delivery dependency is unavailable", Retryable: true}
	}
	return validationEmailUnverified()
}

func validationEmailUnverified() error {
	return &DeliveryError{Category: "result_unverified", Message: "Email delivery may have occurred before its result could be verified"}
}
