package http

import (
	"context"

	"github.com/gofiber/fiber/v3"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/pipelinewebhooksvc"
)

type pipelineWebhookService interface {
	Accept(context.Context, pipelinewebhooksvc.AcceptRequest) (pipelinewebhooksvc.Acceptance, error)
	ListDeliveries(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug, bool, model.ListRequest) (model.ListResponse[pipelinewebhooksvc.DeliveryDiagnostic], error)
	GetDelivery(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug, string) (pipelinewebhooksvc.DeliveryDiagnostic, error)
	ReplayDelivery(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug, string) (pipelinewebhooksvc.DeliveryDiagnostic, error)
}

func (s *server) ReceivePipelineWebhook(
	c fiber.Ctx,
	receiverID string,
	params api.ReceivePipelineWebhookParams,
) error {
	if len(c.Body()) > pipelinewebhooksvc.MaxDeliveryBodyBytes {
		return apierror.New(fiber.StatusRequestEntityTooLarge, apierror.CodeValidationFailed, "Webhook body exceeds the delivery limit")
	}
	_, err := s.pipelineWebhookService.Accept(c.Context(), pipelinewebhooksvc.AcceptRequest{
		ReceiverID: receiverID,
		KeyVersion: params.BraidplaneWebhookKeyVersion,
		Timestamp:  params.BraidplaneWebhookTimestamp,
		DeliveryID: params.BraidplaneWebhookDeliveryID,
		Signature:  params.BraidplaneWebhookSignature,
		Body:       append([]byte(nil), c.Body()...),
	})
	if err != nil {
		return mapServiceError(err)
	}
	return c.Status(fiber.StatusAccepted).Send(nil)
}

func (s *server) ListPipelineWebhookDeliveries(c fiber.Ctx, slugParam api.SlugParam, projectSlugParam api.ProjectSlugParam, environmentSlugParam api.EnvironmentSlugParam, triggerSlugParam api.PipelineTriggerSlugParam, params api.ListPipelineWebhookDeliveriesParams) error {
	orgSlug, projectSlug, environmentSlug, triggerSlug, err := parsePipelineTriggerSlugs(slugParam, projectSlugParam, environmentSlugParam, triggerSlugParam)
	if err != nil {
		return err
	}
	if err := s.canOrg(c, orgSlug, model.Read, model.ResourcePipelineTriggers); err != nil {
		return err
	}
	result, err := s.listPipelineWebhookDeliveries(c.Context(), s.restRelatedReadAccess(c, orgSlug), orgSlug, projectSlug, environmentSlug, triggerSlug, params)
	if err != nil {
		return err
	}
	return c.JSON(result)
}

func (s *server) listPipelineWebhookDeliveries(ctx context.Context, access relatedReadAccess, org, project, env, trigger slug.Slug, params api.ListPipelineWebhookDeliveriesParams) (api.PipelineWebhookDeliveryListResponse, error) {
	target := model.AuthorizationTarget{Kind: "pipeline_triggers", ProjectSlug: project, EnvironmentSlug: env, Slug: trigger}
	includeHistory, err := optionalAuthorizationResult(ctx, access.check(ctx, model.ResourcePipelineTriggers, target, "delivery_history", ""))
	if err != nil {
		return api.PipelineWebhookDeliveryListResponse{}, err
	}
	response, err := s.pipelineWebhookService.ListDeliveries(ctx, org, project, env, trigger, includeHistory, model.ListRequest{
		Limit: int(valueOrZero(params.Limit)), Cursor: valueOrZero(params.Cursor), Direction: string(valueOrZero(params.Direction)),
	})
	if err != nil {
		return api.PipelineWebhookDeliveryListResponse{}, mapServiceErrorContext(ctx, err)
	}
	items := make([]api.PipelineWebhookDelivery, len(response.Items))
	for i := range response.Items {
		items[i] = pipelineWebhookDeliveryToAPI(response.Items[i])
	}
	return api.PipelineWebhookDeliveryListResponse{Deliveries: items, HasMore: response.HasMore, NextCursor: response.NextCursor, PrevCursor: response.PrevCursor}, nil
}

func (s *server) GetPipelineWebhookDelivery(c fiber.Ctx, slugParam api.SlugParam, projectSlugParam api.ProjectSlugParam, environmentSlugParam api.EnvironmentSlugParam, triggerSlugParam api.PipelineTriggerSlugParam, deliveryID api.PipelineWebhookDeliveryIDParam) error {
	orgSlug, projectSlug, environmentSlug, triggerSlug, err := parsePipelineTriggerSlugs(slugParam, projectSlugParam, environmentSlugParam, triggerSlugParam)
	if err != nil {
		return err
	}
	if err := s.canOrg(c, orgSlug, model.Read, model.ResourcePipelineTriggers); err != nil {
		return err
	}
	result, err := s.getPipelineWebhookDelivery(c.Context(), orgSlug, projectSlug, environmentSlug, triggerSlug, deliveryID)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(result)
}

func (s *server) getPipelineWebhookDelivery(ctx context.Context, org, project, env, trigger slug.Slug, deliveryID string) (api.PipelineWebhookDelivery, error) {
	delivery, err := s.pipelineWebhookService.GetDelivery(ctx, org, project, env, trigger, deliveryID)
	if err != nil {
		return api.PipelineWebhookDelivery{}, err
	}
	return pipelineWebhookDeliveryToAPI(delivery), nil
}

func (s *server) ReplayPipelineWebhookDelivery(c fiber.Ctx, slugParam api.SlugParam, projectSlugParam api.ProjectSlugParam, environmentSlugParam api.EnvironmentSlugParam, triggerSlugParam api.PipelineTriggerSlugParam, deliveryID api.PipelineWebhookDeliveryIDParam) error {
	orgSlug, projectSlug, environmentSlug, triggerSlug, err := parsePipelineTriggerSlugs(slugParam, projectSlugParam, environmentSlugParam, triggerSlugParam)
	if err != nil {
		return err
	}
	if err := s.canOrg(c, orgSlug, model.Update, model.ResourcePipelineTriggers); err != nil {
		return err
	}
	delivery, err := s.replayPipelineWebhookDelivery(c.Context(), orgSlug, projectSlug, environmentSlug, triggerSlug, deliveryID, func(_ context.Context, pipeline slug.Slug) (context.Context, error) {
		err := s.canPipeline(c, orgSlug, projectSlug, environmentSlug, pipeline, model.Execute)
		return c.Context(), err
	})
	if err != nil {
		var authErr *apierror.Error
		if xerror.As(err, &authErr) {
			return authErr
		}
		return mapServiceError(err)
	}
	return c.JSON(pipelineWebhookDeliveryToAPI(delivery))
}

func (s *server) replayPipelineWebhookDelivery(ctx context.Context, org, project, env, trigger slug.Slug, deliveryID string, authorize func(context.Context, slug.Slug) (context.Context, error)) (pipelinewebhooksvc.DeliveryDiagnostic, error) {
	recorded, err := s.pipelineWebhookService.GetDelivery(ctx, org, project, env, trigger, deliveryID)
	if err != nil {
		return pipelinewebhooksvc.DeliveryDiagnostic{}, err
	}
	ctx, err = authorize(ctx, recorded.PipelineSlug)
	if err != nil {
		return pipelinewebhooksvc.DeliveryDiagnostic{}, err
	}
	return s.pipelineWebhookService.ReplayDelivery(ctx, org, project, env, trigger, deliveryID)
}

func pipelineWebhookDeliveryToAPI(delivery pipelinewebhooksvc.DeliveryDiagnostic) api.PipelineWebhookDelivery {
	var failureKind *api.PipelineWebhookDeliveryFailureKind
	if delivery.FailureKind != nil {
		value := api.PipelineWebhookDeliveryFailureKind(*delivery.FailureKind)
		failureKind = &value
	}
	return api.PipelineWebhookDelivery{
		ReceiverId: delivery.ReceiverID, DeliveryId: delivery.DeliveryID, PayloadDigest: delivery.PayloadDigest,
		PayloadSizeBytes: delivery.PayloadSizeBytes, TriggerSlug: api.Slug(delivery.TriggerSlug), TriggerRevision: delivery.TriggerRevision,
		PipelineSlug: api.Slug(delivery.PipelineSlug), Status: api.PipelineWebhookDeliveryStatus(delivery.Status),
		MappedInputNames: append([]string{}, delivery.MappedInputNames...), LinkedRunSlug: nullableSlug(delivery.LinkedRunSlug),
		AttemptNumber: delivery.AttemptNumber, DuplicateCount: delivery.DuplicateCount,
		FailureKind: failureKind, FailureReason: delivery.FailureReason, NextRetryAt: nullableTimestamp(delivery.NextRetryAt),
		ReceivedAt: delivery.ReceivedAt, StartedAt: nullableTimestamp(delivery.StartedAt), CompletedAt: nullableTimestamp(delivery.CompletedAt),
		LastDuplicateAt: nullableTimestamp(delivery.LastDuplicateAt), UpdatedAt: delivery.UpdatedAt,
		ReplayAvailable: delivery.ReplayAvailable, ReplayUnavailableReason: delivery.ReplayUnavailableReason,
	}
}

func valueOrZero[T any](value *T) T {
	if value == nil {
		var zero T
		return zero
	}
	return *value
}
