package notificationsvc

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/queue"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	reponotifications "github.com/Braidplane/braidplane-core/postgres/notifications"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

var ErrAlertTestResultUnverified = xerror.New(
	xerror.KindUnavailable, "ALERT_TEST_RESULT_UNVERIFIED", "The test notification may have been sent before its result could be verified",
)

func (s *service) enqueueDelegatedAlertTest(ctx context.Context, tx postgres.DBTX, destination *reponotifications.AlertDestination, actor model.EventActor) (*AlertDestinationTestResult, error) {
	if s.alertTestQueue == nil {
		return nil, xerror.ExecutionUnavailable().Detail("delegated alert test queue is unavailable")
	}
	size := 1
	switch destination.Type {
	case model.AlertDestinationTypeSlack:
	case model.AlertDestinationTypeEmail:
		recipients, err := parseNotificationEmailRecipients(destination.NonSecretConfig)
		if err != nil {
			return nil, err
		}
		size = len(recipients)
	default:
		return nil, ErrDestinationTestUnsupported
	}
	hash, err := alertTestDestinationHash(destination)
	if err != nil {
		return nil, err
	}
	result := &AlertDestinationTestResult{
		DestinationSlug: destination.Slug, DestinationType: destination.Type,
		RecipientCount: size, EnqueuedJobs: make([]AlertDestinationTestJob, 0, size),
	}
	for index := range size {
		args := jobs.AlertTestArgs{
			Delegated: true, OrganizationSlug: destination.OrgSlug, DestinationSlug: destination.Slug,
			DestinationHash: hash, Actor: actor, RecipientIndex: index,
		}
		job, err := s.alertTestQueue.EnqueueTx(ctx, tx, queue.EnqueueRequest{
			Args: args, Queue: jobs.DelegatedAlertTestQueue, InitiatingAccount: actor.UserSlugValue(),
		})
		if err != nil {
			return nil, err
		}
		if err := authorization.SaveQueuedDelegation(ctx, tx, job.ID, delegatedAlertTestInput(args), args); err != nil {
			return nil, err
		}
		result.EnqueuedJobs = append(result.EnqueuedJobs, AlertDestinationTestJob{Kind: job.Kind, Queue: job.Queue, State: job.State})
	}
	return result, nil
}

func delegatedAlertTestInput(args jobs.AlertTestArgs) authorization.Input {
	return authorization.QueuedActorInput(authorization.Input{
		Operation: "testAlertDestination", OrgSlug: &args.OrganizationSlug,
		Action: model.Update, Resource: model.ResourceAlertDestinations,
		Target: model.AuthorizationTarget{Kind: "alert_destinations", Slug: args.DestinationSlug},
	}, args.Actor)
}

func alertTestDestinationHash(destination *reponotifications.AlertDestination) (string, error) {
	content, err := json.Marshal(struct {
		Name, Type string
		Config     json.RawMessage
		Revision   int64
	}{destination.Name, destination.Type.String(), destination.NonSecretConfig, destination.UpdatedAt.UnixNano()})
	if err != nil {
		return "", xerror.Unexpected().With(err)
	}
	hash := sha256.Sum256(content)
	return hex.EncodeToString(hash[:]), nil
}

func (s *service) DeliverDelegatedAlertTest(ctx context.Context, jobID int64, args jobs.AlertTestArgs,
	sendEmail func(context.Context, model.NotificationEmailRecipient, model.NotificationEmail) error,
) error {
	if !args.Delegated || jobID <= 0 {
		return authorization.ErrQueuedDelegationDenied
	}
	var destination *reponotifications.AlertDestination
	check := func(ctx context.Context) error {
		return authorization.RunQueuedOperation(ctx, s.txm, jobID, true, delegatedAlertTestInput(args), args, func(ctx context.Context) error {
			return s.txm.RunRead(ctx, func(ctx context.Context, db postgres.DBTX) error {
				current, err := s.repo.FindAlertDestinationBySlug(ctx, db, args.OrganizationSlug, args.DestinationSlug)
				if err != nil {
					return err
				}
				hash, err := alertTestDestinationHash(current)
				if err != nil {
					return err
				}
				if !current.Enabled || hash != args.DestinationHash {
					return authorization.ErrQueuedAuthorityLost
				}
				destination = current
				return nil
			})
		})
	}
	if err := check(ctx); err != nil {
		return err
	}
	if err := s.sendDelegatedAlertTest(ctx, destination, args.RecipientIndex, sendEmail); err != nil {
		return err
	}
	if err := check(ctx); err != nil {
		// The provider accepted the send. A retry could duplicate it.
		return ErrAlertTestResultUnverified.With(err)
	}
	return nil
}

func (s *service) sendDelegatedAlertTest(ctx context.Context, destination *reponotifications.AlertDestination, index int,
	sendEmail func(context.Context, model.NotificationEmailRecipient, model.NotificationEmail) error,
) error {
	switch destination.Type {
	case model.AlertDestinationTypeSlack:
		err := s.sendConnectionMessage(ctx, destination.OrgSlug, destination.Type, destination.NonSecretConfig, "Braidplane alert destination test: "+destination.Name)
		if err != nil {
			var deliveryErr *DeliveryError
			if !xerror.As(err, &deliveryErr) || deliveryErr.Category == "provider_unavailable" {
				return ErrAlertTestResultUnverified
			}
		}
		return err
	case model.AlertDestinationTypeEmail:
		recipients, err := parseNotificationEmailRecipients(destination.NonSecretConfig)
		if err != nil {
			return err
		}
		if index < 0 || index >= len(recipients) {
			return authorization.ErrQueuedDelegationDenied
		}
		if err := sendEmail(ctx, recipients[index], alertDestinationTestNotification(destination.OrgSlug, destination.Slug)); err != nil {
			return ErrAlertTestResultUnverified
		}
		return nil
	default:
		return ErrDestinationTestUnsupported
	}
}
