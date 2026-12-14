package notificationsvc

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/executiondelivery"
	"github.com/Braidplane/braidplane-core/pkg/queue"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	repocredentials "github.com/Braidplane/braidplane-core/postgres/credentials"
	reponotifications "github.com/Braidplane/braidplane-core/postgres/notifications"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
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
	var credentialRevision string
	switch destination.Type {
	case model.AlertDestinationTypeSlack:
		if _, ok := s.connectionProviders[destination.Type].(pinnedConnectionProvider); !ok {
			return nil, xerror.ExecutionUnavailable().Detail("delegated Slack delivery is unavailable")
		}
		credential, err := slackTestCredential(ctx, tx, destination)
		if err != nil {
			return nil, err
		}
		credentialRevision = credentialssvc.AuditCredentialVersion(credential.Slug, credential.UpdatedAt)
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
	requests := make([]queue.EnqueueRequest, 0, size)
	payloads := make([]jobs.AlertTestArgs, 0, size)
	base := jobs.AlertTestArgs{
		Delegated: true, OrganizationSlug: destination.OrgSlug, DestinationSlug: destination.Slug,
		DestinationHash: hash, CredentialRevision: credentialRevision, Actor: reqctx.AttributedActor(ctx, destination.OrgSlug, actor),
	}
	for index := range size {
		args := base
		args.RecipientIndex = index
		requests = append(requests, queue.EnqueueRequest{Args: args, Queue: jobs.DelegatedAlertTestQueue})
		payloads = append(payloads, args)
	}
	inserted, err := s.enqueueDelegatedAlertTestJobs(ctx, tx, requests, payloads, base)
	if err != nil {
		return nil, err
	}
	for _, job := range inserted {
		result.EnqueuedJobs = append(result.EnqueuedJobs, AlertDestinationTestJob{Kind: job.Kind, Queue: job.Queue, State: job.State})
	}
	return result, nil
}

func (s *service) enqueueDelegatedAlertTestJobs(ctx context.Context, tx postgres.DBTX, requests []queue.EnqueueRequest, payloads []jobs.AlertTestArgs, base jobs.AlertTestArgs) ([]queue.QueuedJob, error) {
	account := base.Actor.UserSlugValue()
	input := delegatedAlertTestInput(base)
	if batch, ok := s.alertTestQueue.(queue.BatchEnqueuer); ok {
		inserted, err := batch.EnqueueBatchTx(ctx, tx, account, requests)
		if err != nil {
			return nil, err
		}
		ids := make([]int64, 0, len(inserted))
		for _, job := range inserted {
			ids = append(ids, job.ID)
		}
		if err := authorization.SaveFreshQueuedDelegations(ctx, tx, ids, input, payloads); err != nil {
			return nil, err
		}
		return inserted, nil
	}

	inserted := make([]queue.QueuedJob, 0, len(requests))
	for i, request := range requests {
		request.InitiatingAccount = account
		job, err := s.alertTestQueue.EnqueueTx(ctx, tx, request)
		if err != nil {
			return nil, err
		}
		if err := authorization.SaveQueuedDelegation(ctx, tx, job.ID, input, payloads[i]); err != nil {
			return nil, err
		}
		inserted = append(inserted, job)
	}
	return inserted, nil
}

type pinnedConnectionProvider interface {
	SendPinned(context.Context, slug.Slug, slug.Slug, string, string, model.EventActor) error
}

func slackTestCredential(ctx context.Context, db postgres.DBTX, destination *reponotifications.AlertDestination) (repocredentials.NotificationConnectionCredential, error) {
	connection, err := connectionSlug(destination.NonSecretConfig)
	if err != nil {
		return repocredentials.NotificationConnectionCredential{}, err
	}
	credential, err := repocredentials.New().FindNotificationConnectionCredential(ctx, db, repocredentials.ResolveRuntimeCredentialParams{
		OwnerKind: repocredentials.OwnerKindNotificationConnection, OrgSlug: destination.OrgSlug, NotificationConnectionSlug: connection,
	})
	if xerror.Is(err, repocredentials.ErrCredentialNotFound) || (err == nil &&
		(credential.Provider != "slack" || credential.Kind != "oauth2_grant" || credential.Status != "active")) {
		return repocredentials.NotificationConnectionCredential{}, authorization.ErrQueuedAuthorityLost
	}
	return credential, err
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
	load := func(ctx context.Context) (*reponotifications.AlertDestination, string, error) {
		var destination *reponotifications.AlertDestination
		var version string
		err := authorization.RunQueuedOperation(postgres.WithoutTransaction(ctx), s.txm, jobID, true, delegatedAlertTestInput(args), args, func(ctx context.Context) error {
			return s.txm.RunRead(ctx, func(ctx context.Context, db postgres.DBTX) error {
				current, err := s.repo.FindAlertDestinationBySlug(ctx, db, args.OrganizationSlug, args.DestinationSlug)
				if xerror.Is(err, ErrDestinationNotFound) {
					return authorization.ErrQueuedAuthorityLost
				}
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
				if current.Type == model.AlertDestinationTypeSlack {
					credential, err := slackTestCredential(ctx, db, current)
					if err != nil {
						return err
					}
					if credentialssvc.AuditCredentialVersion(credential.Slug, credential.UpdatedAt) != args.CredentialRevision {
						return authorization.ErrQueuedAuthorityLost
					}
					version = credentialssvc.RuntimeCredentialVersion(credential.Slug, credential.UpdatedAt)
				}
				destination = current
				return nil
			})
		})
		return destination, version, err
	}
	destination, version, err := load(ctx)
	if err != nil {
		return err
	}
	check := func(ctx context.Context) error {
		_, _, err := load(ctx)
		return err
	}
	ctx = providercall.WithCheck(ctx, check)
	if err := s.sendDelegatedAlertTest(ctx, destination, args, version, sendEmail); err != nil {
		return err
	}
	if err := check(ctx); err != nil {
		// The provider accepted the send. A retry could duplicate it.
		return ErrAlertTestResultUnverified.With(err)
	}
	return nil
}

func (s *service) sendDelegatedAlertTest(ctx context.Context, destination *reponotifications.AlertDestination, args jobs.AlertTestArgs, version string,
	sendEmail func(context.Context, model.NotificationEmailRecipient, model.NotificationEmail) error,
) error {
	switch destination.Type {
	case model.AlertDestinationTypeSlack:
		connection, err := connectionSlug(destination.NonSecretConfig)
		if err != nil {
			return err
		}
		provider, ok := s.connectionProviders[destination.Type].(pinnedConnectionProvider)
		if !ok {
			return authorization.ErrQueuedAuthorityLost
		}
		err = provider.SendPinned(ctx, destination.OrgSlug, connection, "Braidplane alert destination test: "+destination.Name, version, args.Actor)
		if err != nil {
			if xerror.Is(err, credentialssvc.ErrRuntimeCredentialChanged) || xerror.Is(err, credentialssvc.ErrProviderGrantRevoked) ||
				xerror.Is(err, credentialssvc.ErrCredentialNotFound) {
				return authorization.ErrQueuedAuthorityLost
			}
			if executiondelivery.IsNotExecuted(err) || xerror.Is(err, authorization.ErrQueuedAuthorityLost) ||
				xerror.Is(err, authorization.ErrQueuedDelegationDenied) {
				return err
			}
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
		if args.RecipientIndex < 0 || args.RecipientIndex >= len(recipients) {
			return authorization.ErrQueuedDelegationDenied
		}
		if err := providercall.Check(ctx); err != nil {
			return err
		}
		if err := sendEmail(ctx, recipients[args.RecipientIndex], alertDestinationTestNotification(destination.OrgSlug, destination.Slug)); err != nil {
			if executiondelivery.IsNotExecuted(err) {
				return err
			}
			return ErrAlertTestResultUnverified
		}
		return nil
	default:
		return ErrDestinationTestUnsupported
	}
}
