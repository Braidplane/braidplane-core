package pipelinewebhooksvc

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/pipelinetriggers"
	"github.com/Braidplane/braidplane-core/postgres/pipelinewebhooks"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

func standingWebhookTarget(delivery pipelinewebhooks.Delivery, run slug.Slug) authorization.StandingWebhookTarget {
	receiver := delivery.Receiver
	return authorization.StandingWebhookTarget{
		StandingTriggerTarget: standingWebhookTrigger(receiver),
		ReceiverID:            delivery.ReceiverID, DeliveryID: delivery.DeliveryID,
		DeliveryRecordID: delivery.DatabaseID, Run: run, Attempt: delivery.AttemptNumber,
	}
}

func standingWebhookTrigger(receiver pipelinewebhooks.Receiver) authorization.StandingTriggerTarget {
	return authorization.StandingTriggerTarget{
		Org: receiver.OrgSlug, Project: receiver.ProjectSlug, Environment: receiver.EnvironmentSlug,
		Trigger: receiver.TriggerSlug, Revision: receiver.TriggerRevision, Pipeline: receiver.PipelineSlug,
	}
}

func (s *Service) checkStandingWebhookIntake(ctx context.Context, tx postgres.DBTX, receiverID string, receiver pipelinewebhooks.Receiver, keyVersion int) (authorization.DelegatedPrincipal, error) {
	if !receiver.StandingDelegated {
		return authorization.DelegatedPrincipal{}, nil
	}
	protected, err := pipelinetriggers.NewRepository().LockPipelineTriggerTopology(ctx, tx, receiver.OrgSlug, receiver.ProjectSlug, receiver.EnvironmentSlug)
	if protected || xerror.Is(err, pipelinetriggers.ErrPipelineTriggerDependencyMissing) {
		return authorization.DelegatedPrincipal{}, ErrVerificationFailed
	}
	if err != nil {
		return authorization.DelegatedPrincipal{}, err
	}
	if err := s.repo.LockStandingIntakeReceiver(ctx, tx, receiverID, receiver, keyVersion); err != nil {
		if xerror.Is(err, pipelinewebhooks.ErrReceiverNotFound) {
			return authorization.DelegatedPrincipal{}, ErrVerificationFailed
		}
		return authorization.DelegatedPrincipal{}, err
	}
	principal, err := authorization.CheckStandingTriggerDelegation(ctx, tx, standingWebhookTrigger(receiver))
	if xerror.Is(err, authorization.ErrQueuedAuthorityLost) {
		return authorization.DelegatedPrincipal{}, ErrVerificationFailed
	}
	return principal, err
}

func (s *Service) webhookVerificationKey(ctx context.Context, receiverID string, receiver pipelinewebhooks.Receiver, keyVersion int) ([]byte, error) {
	params := credentialssvc.ResolvePipelineWebhookSecretParams{
		OrgSlug: receiver.OrgSlug, ProjectSlug: receiver.ProjectSlug, EnvironmentSlug: receiver.EnvironmentSlug,
		TriggerSlug: receiver.TriggerSlug, ReceiverID: receiverID, TriggerRevision: receiver.TriggerRevision, KeyVersion: keyVersion,
	}
	if !receiver.StandingDelegated {
		return s.secrets.ResolvePipelineWebhookSecret(ctx, params)
	}
	return inWebhookIntakeTx(ctx, s.txm, true, func(ctx context.Context, tx postgres.DBTX) ([]byte, error) {
		if _, err := s.checkStandingWebhookIntake(ctx, tx, receiverID, receiver, keyVersion); err != nil {
			return nil, err
		}
		return s.secrets.ResolvePipelineWebhookSecret(ctx, params)
	})
}

func inWebhookIntakeTx[T any](ctx context.Context, txm postgres.TransactionManager, standing bool, run func(context.Context, postgres.DBTX) (T, error)) (T, error) {
	if !standing {
		return postgres.InTx(ctx, txm, run)
	}
	ctx = postgres.WithConsistentSnapshot(ctx)
	const maxAttempts = 4
	var result T
	var err error
	for range maxAttempts {
		result, err = postgres.InTx(ctx, txm, run)
		var conflict *pgconn.PgError
		if ctx.Err() != nil || !xerror.As(err, &conflict) || conflict.Code != "40001" {
			break
		}
	}
	return result, err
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
