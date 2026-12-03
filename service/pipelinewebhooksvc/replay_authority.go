package pipelinewebhooksvc

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"

	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/pipelinewebhooks"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

// Retry numbers and the resulting pinned version advance in the delivery state.
// The signed payload and receiver policy stay fixed for the replay.
type replayRequest struct {
	ReceiverID, DeliveryID, PayloadDigest string
	Receiver                              pipelinewebhooks.Receiver
	RunSlug                               slug.Slug
	Actor                                 model.EventActor
	EnvelopeHash                          [sha256.Size]byte
	EnvelopeExpiresAt                     int64
}

func (s *Service) verifyReplayAttempt(ctx context.Context, tx postgres.DBTX, args jobs.PipelineWebhookDeliveryArgs, admitted pipelinewebhooks.Delivery) error {
	// Serialize result publication with expiry or refusal of this delivery.
	if err := pipelinewebhooks.LockReplayAttempt(ctx, tx, args.ReceiverID, args.DeliveryID, args.RunAttempt); err != nil {
		if xerror.Is(err, pipelinewebhooks.ErrDeliveryNotFound) {
			return authorization.ErrQueuedAuthorityLost
		}
		return err
	}
	current, err := s.repo.Load(ctx, tx, args.ReceiverID, args.DeliveryID, args.RunAttempt, s.clock.Now().UTC())
	if xerror.Is(err, pipelinewebhooks.ErrDeliveryNotFound) {
		return authorization.ErrQueuedAuthorityLost
	}
	if err != nil {
		return err
	}
	if current.DelegatedReplayJobID != admitted.DelegatedReplayJobID || current.ReplayWorkerJobID != admitted.ReplayWorkerJobID ||
		(args.FinalizeOnly && current.DelegatedFinalizationJobID != args.WorkerJobID) ||
		current.PipelineVersionSpecHash != admitted.PipelineVersionSpecHash {
		return authorization.ErrQueuedDelegationDenied
	}
	before, err := json.Marshal(replayAuthorizationRequest(admitted))
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	after, err := json.Marshal(replayAuthorizationRequest(current))
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	if !bytes.Equal(before, after) {
		return authorization.ErrQueuedDelegationDenied
	}
	return nil
}

func replayAuthorizationRequest(delivery pipelinewebhooks.Delivery) replayRequest {
	return replayRequest{
		ReceiverID: delivery.ReceiverID, DeliveryID: delivery.DeliveryID, PayloadDigest: delivery.PayloadDigest,
		Receiver: delivery.Receiver, RunSlug: delivery.RunSlug, Actor: delivery.DelegatedReplayActor,
		EnvelopeHash: sha256.Sum256(delivery.EncryptedEnvelope), EnvelopeExpiresAt: delivery.EnvelopeExpiresAt.UnixNano(),
	}
}

func replayAuthorizationInputs(delivery pipelinewebhooks.Delivery) (authorization.Input, authorization.Input) {
	target := model.AuthorizationTarget{
		Kind: "webhook_deliveries", Slug: slug.Slug(delivery.DeliveryID), ParentSlug: delivery.Receiver.TriggerSlug,
		ProjectSlug: delivery.Receiver.ProjectSlug, EnvironmentSlug: delivery.Receiver.EnvironmentSlug,
	}
	primary := authorization.QueuedActorInput(authorization.Input{
		Operation: "replayPipelineWebhookDelivery", OrgSlug: &delivery.Receiver.OrgSlug,
		Action: model.Update, Resource: model.ResourcePipelineTriggers, Target: target,
	}, delivery.DelegatedReplayActor)
	return primary, authorization.Input{
		Action: model.Execute, Resource: model.ResourcePipelines,
		Target: model.AuthorizationTarget{
			Kind: "deployed_pipelines", Slug: delivery.Receiver.PipelineSlug,
			ProjectSlug: delivery.Receiver.ProjectSlug, EnvironmentSlug: delivery.Receiver.EnvironmentSlug,
		},
	}
}

func (s *Service) refuseReplay(ctx context.Context, args jobs.PipelineWebhookDeliveryArgs, delivery pipelinewebhooks.Delivery, cause error) error {
	now := s.clock.Now().UTC()
	err := s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		if err := pipelinewebhooks.LockReplayAttempt(ctx, tx, args.ReceiverID, args.DeliveryID, args.RunAttempt); err != nil {
			return err
		}
		current, err := s.repo.Load(ctx, tx, args.ReceiverID, args.DeliveryID, args.RunAttempt, now)
		if err != nil {
			return err
		}
		if current.DelegatedReplayJobID != delivery.DelegatedReplayJobID || current.ReplayWorkerJobID != delivery.ReplayWorkerJobID ||
			(args.FinalizeOnly && current.DelegatedFinalizationJobID != args.WorkerJobID) {
			return nil
		}
		if err := s.repo.MarkRunning(ctx, tx, args.ReceiverID, args.DeliveryID, args.RunAttempt, now); err != nil {
			return err
		}
		run, err := webhookAttemptRunSlug(delivery.RunSlug, args.RunAttempt)
		if err != nil {
			return err
		}
		receiver := delivery.Receiver
		if err := s.executor.CancelRefusedReplayRun(ctx, receiver.OrgSlug, receiver.ProjectSlug, receiver.EnvironmentSlug, run, current.ReplayWorkerJobID, cause); err != nil {
			return err
		}
		// A refused replay must not become a failed-run trigger for another pipeline.
		reason := "queued_authority_unavailable"
		if xerror.Is(cause, writegate.ErrAcknowledgementUncertain) {
			reason = "provider_outcome_uncertain"
		}
		return s.complete(ctx, args, "rejected", "platform", reason, now, delivery.EnvelopeExpiresAt)
	})
	if xerror.Is(err, pipelinewebhooks.ErrDeliveryNotFound) {
		return nil
	}
	return err
}
