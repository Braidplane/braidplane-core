package pipelinewebhooksvc

import (
	"context"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/pipelinewebhooks"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

func standingWebhookTarget(delivery pipelinewebhooks.Delivery, run slug.Slug) authorization.StandingWebhookTarget {
	receiver := delivery.Receiver
	return authorization.StandingWebhookTarget{
		StandingTriggerTarget: authorization.StandingTriggerTarget{
			Org: receiver.OrgSlug, Project: receiver.ProjectSlug, Environment: receiver.EnvironmentSlug,
			Trigger: receiver.TriggerSlug, Revision: receiver.TriggerRevision, Pipeline: receiver.PipelineSlug,
		},
		ReceiverID: delivery.ReceiverID, DeliveryID: delivery.DeliveryID,
		DeliveryRecordID: delivery.DatabaseID, Run: run, Attempt: delivery.AttemptNumber,
	}
}

func (s *Service) refuseStandingDelivery(ctx context.Context, args jobs.PipelineWebhookDeliveryArgs, target authorization.StandingWebhookTarget, cause error) error {
	now := s.clock.Now().UTC()
	err := s.txm.RunInTx(postgres.WithConsistentSnapshot(ctx), func(ctx context.Context, tx postgres.DBTX) error {
		if _, err := authorization.CheckStandingWebhookRun(ctx, tx, target, args.WorkerJobID); err != nil &&
			!xerror.Is(err, authorization.ErrQueuedAuthorityLost) {
			return err
		}
		if err := s.repo.MarkRunning(ctx, tx, target.ReceiverID, target.DeliveryID, target.Attempt, now); err != nil {
			return err
		}
		if err := s.executor.CancelRefusedReplayRun(ctx, target.Org, target.Project, target.Environment, target.Run, args.WorkerJobID, cause); err != nil {
			return err
		}
		reason := "queued_authority_unavailable"
		if xerror.Is(cause, writegate.ErrAcknowledgementUncertain) {
			reason = "provider_outcome_uncertain"
		}
		return s.repo.Complete(ctx, tx, pipelinewebhooks.CompleteParams{
			ReceiverID: target.ReceiverID, DeliveryID: target.DeliveryID, AttemptNumber: target.Attempt,
			Status: "rejected", FailureKind: "platform", DecisionReason: reason, CompletedAt: now,
		})
	})
	if xerror.Is(err, pipelinewebhooks.ErrDeliveryNotFound) {
		return nil
	}
	return err
}

func (s *Service) expireStandingDelivery(ctx context.Context, args jobs.PipelineWebhookDeliveryArgs, now time.Time) error {
	return s.txm.RunInTx(postgres.WithConsistentSnapshot(ctx), func(ctx context.Context, tx postgres.DBTX) error {
		delivery, err := s.repo.GetIntake(ctx, tx, args.ReceiverID, args.DeliveryID)
		if xerror.Is(err, pipelinewebhooks.ErrDeliveryNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		delivery.AttemptNumber = args.RunAttempt
		run, err := webhookAttemptRunSlug(delivery.RunSlug, args.RunAttempt)
		if err != nil {
			return err
		}
		target := standingWebhookTarget(delivery, run)
		target.FinalizeOnly = args.FinalizeOnly
		if _, err := authorization.CheckStandingWebhookRun(ctx, tx, target, args.WorkerJobID); err != nil {
			if xerror.Is(err, authorization.ErrQueuedDelegationDenied) {
				return nil
			}
			if !xerror.Is(err, authorization.ErrQueuedAuthorityLost) {
				return err
			}
		}
		expired, err := pipelinewebhooks.ExpireOwnedStandingDelivery(ctx, tx, target.Org, target.DeliveryRecordID, target.Attempt, now)
		if err != nil || !expired {
			return err
		}
		return s.executor.CancelRefusedReplayRun(ctx, target.Org, target.Project, target.Environment,
			target.Run, args.WorkerJobID, authorization.ErrQueuedAuthorityLost)
	})
}
