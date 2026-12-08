package http

import (
	"context"
	"fmt"

	"github.com/gofiber/fiber/v3"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
	pipelineschedule "github.com/Braidplane/braidplane-core/pkg/pipeline/schedule"
	"github.com/Braidplane/braidplane-core/pkg/ptr"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/pipelinetriggersvc"
)

// CreatePipelineTrigger creates an environment-scoped pipeline trigger.
func (s *server) CreatePipelineTrigger(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
) error {
	orgSlug, projectSlug, environmentSlug, err := parseOrgProjectEnvironmentSlugs(
		slugParam,
		projectSlugParam,
		environmentSlugParam,
	)
	if err != nil {
		return err
	}
	if err := s.canOrg(c, orgSlug, model.Create, model.ResourcePipelineTriggers); err != nil {
		return err
	}
	var req api.NewPipelineTrigger
	if err := c.Bind().Body(&req); err != nil {
		return apierror.InvalidRequestBody()
	}
	newTrigger, err := newPipelineTriggerFromAPI(req)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid pipeline trigger request: %v", err))
	}
	delegated := authorization.DelegatedSource(c.Context()) != ""
	switch {
	case delegated:
		ctx, err := s.authorizeDelegatedTriggerDefinition(c.Context(), s.restRelatedReadAccess(c, orgSlug).input, projectSlug, environmentSlug, newTrigger.PipelineSlug, newTrigger.CompletionConfig)
		if err != nil {
			return err
		}
		c.SetContext(ctx)
	case newTrigger.Type == model.PipelineTriggerTypeSchedule || newTrigger.Type == model.PipelineTriggerTypeWebhook:
		if err := s.canPipeline(c, orgSlug, projectSlug, environmentSlug, newTrigger.PipelineSlug, model.Execute); err != nil {
			return err
		}
	case newTrigger.Type == model.PipelineTriggerTypeCompletion:
		if err := s.canCompletionTrigger(c, orgSlug, projectSlug, environmentSlug, newTrigger.PipelineSlug, newTrigger.CompletionConfig); err != nil {
			return err
		}
	}
	trigger, err := s.pipelineTriggersService.CreatePipelineTrigger(
		c.Context(),
		orgSlug,
		projectSlug,
		environmentSlug,
		newTrigger,
		s.eventActor(c),
	)
	if err != nil {
		return mapServiceError(err)
	}
	if delegated {
		return c.Status(fiber.StatusCreated).JSON(api.PipelineTriggerIssuanceResponse{PipelineTrigger: pipelineTriggerToAPI(trigger)})
	}
	if trigger != nil && trigger.WebhookSecret != nil {
		c.Set(fiber.HeaderCacheControl, "no-store")
	}
	return c.Status(fiber.StatusCreated).JSON(pipelineTriggerIssuanceToAPI(trigger))
}

// ListPipelineTriggers lists environment-scoped pipeline trigger definitions.
func (s *server) ListPipelineTriggers(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
	params api.ListPipelineTriggersParams,
) error {
	orgSlug, projectSlug, environmentSlug, err := parseOrgProjectEnvironmentSlugs(
		slugParam,
		projectSlugParam,
		environmentSlugParam,
	)
	if err != nil {
		return err
	}
	if err := s.canOrg(c, orgSlug, model.Read, model.ResourcePipelineTriggers); err != nil {
		return err
	}
	response, err := s.listPipelineTriggers(c.Context(), s.restRelatedReadAccess(c, orgSlug), orgSlug, projectSlug, environmentSlug, params)
	if err != nil {
		return err
	}
	return c.JSON(response)
}

func (s *server) listPipelineTriggers(ctx context.Context, access relatedReadAccess, org, project, env slug.Slug, params api.ListPipelineTriggersParams) (api.PipelineTriggerListResponse, error) {
	req, err := listRequestFromPipelineTriggerParams(params)
	if err != nil {
		return api.PipelineTriggerListResponse{}, err
	}
	response, err := s.pipelineTriggersService.ListPipelineTriggers(ctx, org, project, env, req)
	if err != nil {
		return api.PipelineTriggerListResponse{}, mapServiceErrorContext(ctx, err)
	}
	items := make([]api.PipelineTrigger, len(response.Items))
	for i := range response.Items {
		trigger := &response.Items[i]
		if err := readCompletionEndpoints(ctx, access, project, trigger); err != nil {
			return api.PipelineTriggerListResponse{}, err
		}
		items[i] = pipelineTriggerToAPI(trigger)
	}
	return api.PipelineTriggerListResponse{
		PipelineTriggers: items,
		HasMore:          response.HasMore,
		NextCursor:       response.NextCursor,
		PrevCursor:       response.PrevCursor,
	}, nil
}

// GetPipelineTrigger returns one environment-scoped pipeline trigger definition.
func (s *server) GetPipelineTrigger(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
	pipelineTriggerSlugParam api.PipelineTriggerSlugParam,
) error {
	orgSlug, projectSlug, environmentSlug, triggerSlug, err := parsePipelineTriggerSlugs(
		slugParam,
		projectSlugParam,
		environmentSlugParam,
		pipelineTriggerSlugParam,
	)
	if err != nil {
		return err
	}
	if err := s.canOrg(c, orgSlug, model.Read, model.ResourcePipelineTriggers); err != nil {
		return err
	}
	result, err := s.getPipelineTrigger(c.Context(), s.restRelatedReadAccess(c, orgSlug), orgSlug, projectSlug, environmentSlug, triggerSlug)
	if err != nil {
		return err
	}
	return c.JSON(result)
}

func (s *server) getPipelineTrigger(ctx context.Context, access relatedReadAccess, org, project, env, triggerSlug slug.Slug) (api.PipelineTrigger, error) {
	trigger, err := s.pipelineTriggersService.GetPipelineTrigger(ctx, org, project, env, triggerSlug)
	if err != nil {
		return api.PipelineTrigger{}, mapServiceErrorContext(ctx, err)
	}
	if err := readCompletionEndpoints(ctx, access, project, trigger); err != nil {
		return api.PipelineTrigger{}, err
	}
	return pipelineTriggerToAPI(trigger), nil
}

// ListPipelineScheduleFires returns persisted diagnostics for one schedule trigger.
func (s *server) ListPipelineScheduleFires(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
	pipelineTriggerSlugParam api.PipelineTriggerSlugParam,
	params api.ListPipelineScheduleFiresParams,
) error {
	orgSlug, projectSlug, environmentSlug, triggerSlug, err := parsePipelineTriggerSlugs(
		slugParam,
		projectSlugParam,
		environmentSlugParam,
		pipelineTriggerSlugParam,
	)
	if err != nil {
		return err
	}
	delegated := authorization.DelegatedSource(c.Context()) != ""
	purpose := ""
	if delegated {
		purpose = "schedule_history"
	}
	target := routeAuthorizationTarget(c, model.ResourcePipelineTriggers)
	if err := s.authorizeOrgTargetFor(c, orgSlug, model.Read, model.ResourcePipelineTriggers, target, false, purpose); err != nil {
		return err
	}
	result, err := s.listPipelineScheduleFires(c.Context(), orgSlug, projectSlug, environmentSlug, triggerSlug, params)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(result)
}

func (s *server) listPipelineScheduleFires(ctx context.Context, org, project, env, trigger slug.Slug, params api.ListPipelineScheduleFiresParams) (api.PipelineScheduleFireListResponse, error) {
	response, err := s.pipelineTriggersService.ListPipelineScheduleFires(
		ctx, org, project, env, trigger,
		listRequestFromPipelineScheduleFireParams(params),
	)
	if err != nil {
		return api.PipelineScheduleFireListResponse{}, err
	}
	delegated := authorization.DelegatedSource(ctx) != ""
	items := make([]api.PipelineScheduleFire, len(response.Items))
	for i := range response.Items {
		items[i] = pipelineScheduleFireToAPI(&response.Items[i])
		if delegated {
			items[i].ErrorSummary, items[i].SourceEventSlug = nil, nil
			if items[i].Preflight != nil {
				items[i].Preflight.Diagnostics = []api.PipelineSchedulePreflightDiagnostic{}
			}
		}
	}
	var preflights *[]api.PipelineSchedulePreflight
	if len(response.UpcomingPreflights) > 0 {
		upcoming := make([]api.PipelineSchedulePreflight, len(response.UpcomingPreflights))
		for i, preflight := range response.UpcomingPreflights {
			upcoming[i] = *pipelineSchedulePreflightToAPI(preflight)
			if delegated {
				upcoming[i].Diagnostics = []api.PipelineSchedulePreflightDiagnostic{}
			}
		}
		preflights = &upcoming
	}
	return api.PipelineScheduleFireListResponse{
		ScheduleFires:      items,
		UpcomingPreflights: preflights,
		HasMore:            response.HasMore,
		NextCursor:         response.NextCursor,
		PrevCursor:         response.PrevCursor,
	}, nil
}

// UpdatePipelineTrigger fully replaces mutable trigger definition fields.
func (s *server) UpdatePipelineTrigger(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
	pipelineTriggerSlugParam api.PipelineTriggerSlugParam,
) error {
	orgSlug, projectSlug, environmentSlug, triggerSlug, err := parsePipelineTriggerSlugs(
		slugParam,
		projectSlugParam,
		environmentSlugParam,
		pipelineTriggerSlugParam,
	)
	if err != nil {
		return err
	}
	if err := s.canOrg(c, orgSlug, model.Update, model.ResourcePipelineTriggers); err != nil {
		return err
	}
	var req api.UpdatePipelineTrigger
	if err := c.Bind().Body(&req); err != nil {
		return apierror.InvalidRequestBody()
	}
	update, err := updatePipelineTriggerFromAPI(req)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid pipeline trigger request: %v", err))
	}
	switch {
	case authorization.DelegatedSource(c.Context()) != "":
		input := s.restRelatedReadAccess(c, orgSlug).input
		ctx, err := s.authorizeDelegatedTriggerDefinition(c.Context(), input, projectSlug, environmentSlug, update.PipelineSlug, update.CompletionConfig)
		if err != nil {
			return err
		}
		ctx, err = s.authorizeReviewedTriggerPin(ctx, input, projectSlug, update)
		if err != nil {
			return err
		}
		c.SetContext(ctx)
	case update.Type == model.PipelineTriggerTypeSchedule || update.Type == model.PipelineTriggerTypeWebhook:
		err = s.canPipeline(c, orgSlug, projectSlug, environmentSlug, update.PipelineSlug, model.Execute)
	case update.Type == model.PipelineTriggerTypeCompletion && update.Enabled && update.CompletionConfig != nil && update.CompletionConfig.ExecutionGrantEnabled:
		err = s.canCompletionTrigger(c, orgSlug, projectSlug, environmentSlug, update.PipelineSlug, update.CompletionConfig)
	}
	if err != nil {
		return err
	}
	trigger, err := s.pipelineTriggersService.UpdatePipelineTrigger(c.Context(), orgSlug, projectSlug, environmentSlug, triggerSlug, update, s.eventActor(c))
	if err != nil {
		return mapServiceErrorContext(c.Context(), err)
	}
	return c.JSON(pipelineTriggerToAPI(trigger))
}

func (s *server) authorizeDelegatedTriggerDefinition(ctx context.Context, input authorization.Input, project, env, pipeline slug.Slug, completion *model.PipelineTriggerCompletionConfig) (context.Context, error) {
	creating := input.Operation == "createPipelineTrigger"
	if completion != nil {
		if creating {
			input.Resource, input.Action = model.ResourcePipelineTriggers, model.Update
			input.Target = model.AuthorizationTarget{Kind: "project_environments", ProjectSlug: project, EnvironmentSlug: env}
			var err error
			ctx, err = s.authorizeRequest(ctx, input, false)
			if err != nil {
				return ctx, err
			}
		}
		input.Resource, input.Action = model.ResourcePipelines, model.Read
		input.Target = model.AuthorizationTarget{Kind: "pipelines", ProjectSlug: project, Slug: completion.UpstreamPipelineSlug}
		var err error
		ctx, err = s.authorizeRequest(ctx, input, false)
		if err != nil {
			return ctx, err
		}
		if !creating || completion.ExecutionGrantEnabled {
			input.Target.Slug = pipeline
			ctx, err = s.authorizeRequest(ctx, input, false)
			if err != nil || !completion.ExecutionGrantEnabled {
				return ctx, err
			}
		}
	}
	input.Resource, input.Action = model.ResourcePipelines, model.Execute
	input.Target = model.AuthorizationTarget{Kind: "deployed_pipelines", ProjectSlug: project, EnvironmentSlug: env, Slug: pipeline}
	return s.authorizeRequest(ctx, input, false)
}

func (s *server) authorizeReviewedTriggerPin(ctx context.Context, input authorization.Input, project slug.Slug, update model.UpdatePipelineTrigger) (context.Context, error) {
	if update.ReviewedPin == nil {
		return ctx, nil
	}
	input.Operation, input.Resource, input.Action = authorization.OperationConfirmPipelineTriggerPin, model.ResourcePipelines, model.Read
	input.Target = model.AuthorizationTarget{Kind: "pipelines", ProjectSlug: project, Slug: update.PipelineSlug}
	ctx, err := s.authorizeRequest(ctx, input, false)
	if err != nil {
		return ctx, err
	}
	return authorization.WithPipelineInputAuthorization(ctx, s.authorizationService, input.Operation), nil
}

// DeletePipelineTrigger deletes one environment-scoped pipeline trigger definition.
func (s *server) DeletePipelineTrigger(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
	pipelineTriggerSlugParam api.PipelineTriggerSlugParam,
) error {
	orgSlug, projectSlug, environmentSlug, triggerSlug, err := parsePipelineTriggerSlugs(
		slugParam,
		projectSlugParam,
		environmentSlugParam,
		pipelineTriggerSlugParam,
	)
	if err != nil {
		return err
	}
	if err := s.canOrg(c, orgSlug, model.Delete, model.ResourcePipelineTriggers); err != nil {
		return err
	}
	if err := s.pipelineTriggersService.DeletePipelineTrigger(
		c.Context(),
		orgSlug,
		projectSlug,
		environmentSlug,
		triggerSlug,
		s.eventActor(c),
	); err != nil {
		return mapServiceError(err)
	}
	return c.SendStatus(fiber.StatusNoContent)
}

func (s *server) PreparePipelineWebhookSecretRotation(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
	pipelineTriggerSlugParam api.PipelineTriggerSlugParam,
) error {
	c.Set(fiber.HeaderCacheControl, "no-store")
	orgSlug, projectSlug, environmentSlug, triggerSlug, err := parsePipelineTriggerSlugs(slugParam, projectSlugParam, environmentSlugParam, pipelineTriggerSlugParam)
	if err != nil {
		return err
	}
	trigger, err := s.authorizeWebhookSecretRotation(c, orgSlug, projectSlug, environmentSlug, triggerSlug)
	if err != nil {
		return err
	}
	authority, ok := s.webhookSecretRotationAuthority()
	if !ok {
		return apierror.New(fiber.StatusServiceUnavailable, "WEBHOOK_ROTATION_REVIEW_UNAVAILABLE", "The first-party rotation review is unavailable")
	}
	tag := pipelinetriggersvc.WebhookSecretRotationETag(trigger)
	if tag == "" {
		return mapServiceError(pipelinetriggersvc.ErrInvalidPipelineTriggerInput.Detail("webhook secret rotation requires a webhook trigger"))
	}
	c.Set(fiber.HeaderETag, tag)
	return c.JSON(webhookSecretRotationReview(authority, orgSlug, projectSlug, environmentSlug, triggerSlug, trigger.PipelineSlug))
}

func (s *server) webhookSecretRotationAuthority() (string, bool) {
	return httpsecurity.MCPOAuthAuthority(s.frontendURL)
}

func webhookSecretRotationReview(authority string, org, project, environment, trigger, pipeline slug.Slug) api.PipelineWebhookSecretRotationReview {
	return api.PipelineWebhookSecretRotationReview{
		ReviewUrl:    fmt.Sprintf("https://%s/orgs/%s/projects/%s/environments/%s/pipeline-triggers/%s/webhook-secret/rotate", authority, org, project, environment, trigger),
		PipelineSlug: pipeline.String(),
	}
}

func (s *server) authorizeWebhookSecretRotation(c fiber.Ctx, orgSlug, projectSlug, environmentSlug, triggerSlug slug.Slug) (*model.PipelineTrigger, error) {
	if err := s.canOrg(c, orgSlug, model.Update, model.ResourcePipelineTriggers); err != nil {
		return nil, err
	}
	return s.webhookSecretRotationTarget(c.Context(), orgSlug, projectSlug, environmentSlug, triggerSlug, func(target model.AuthorizationTarget) error {
		return s.canTarget(c, orgSlug, model.Execute, model.ResourcePipelines, target)
	})
}

func (s *server) webhookSecretRotationTarget(ctx context.Context, org, project, environment, triggerSlug slug.Slug, authorize func(model.AuthorizationTarget) error) (*model.PipelineTrigger, error) {
	trigger, err := s.pipelineTriggersService.GetPipelineTrigger(ctx, org, project, environment, triggerSlug)
	if err != nil {
		return nil, mapServiceErrorContext(ctx, err)
	}
	target := model.AuthorizationTarget{Kind: "deployed_pipelines", ProjectSlug: project, EnvironmentSlug: environment, Slug: trigger.PipelineSlug}
	if err := authorize(target); err != nil {
		return nil, err
	}
	return trigger, nil
}

func (s *server) RotatePipelineWebhookSecret(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
	pipelineTriggerSlugParam api.PipelineTriggerSlugParam,
	params api.RotatePipelineWebhookSecretParams,
) error {
	orgSlug, projectSlug, environmentSlug, triggerSlug, err := parsePipelineTriggerSlugs(slugParam, projectSlugParam, environmentSlugParam, pipelineTriggerSlugParam)
	if err != nil {
		return err
	}
	trigger, err := s.authorizeWebhookSecretRotation(c, orgSlug, projectSlug, environmentSlug, triggerSlug)
	if err != nil {
		return err
	}
	expectedTag := params.IfMatch
	if expectedTag == nil {
		tag := pipelinetriggersvc.WebhookSecretRotationETag(trigger)
		expectedTag = &tag
	}

	secret, err := s.pipelineTriggersService.RotatePipelineWebhookSecret(c.Context(), orgSlug, projectSlug, environmentSlug, triggerSlug, s.eventActor(c), expectedTag)
	if changed := pipelinetriggersvc.ErrWebhookSecretRotationChanged; xerror.Is(err, changed) {
		return apierror.New(fiber.StatusPreconditionFailed, changed.Code(), changed.Message())
	}
	if err != nil {
		return mapServiceError(err)
	}
	c.Set(fiber.HeaderCacheControl, "no-store")
	return c.JSON(api.PipelineWebhookSecretIssuance{KeyVersion: secret.KeyVersion, Value: secret.Value})
}

func newPipelineTriggerFromAPI(req api.NewPipelineTrigger) (model.NewPipelineTrigger, error) {
	triggerSlug, err := optionalAPISlug(req.Slug)
	if err != nil {
		return model.NewPipelineTrigger{}, err
	}
	triggerType, err := pipelineTriggerTypeFromAPI(req.Type)
	if err != nil {
		return model.NewPipelineTrigger{}, err
	}
	pipelineSlug, err := slug.New(req.PipelineSlug)
	if err != nil {
		return model.NewPipelineTrigger{}, err
	}
	versionPolicy, err := pipelineTriggerVersionPolicyFromAPI(req.VersionPolicy)
	if err != nil {
		return model.NewPipelineTrigger{}, err
	}
	retryPolicy, err := pipelineTriggerRetryPolicyFromAPI(req.RetryPolicy)
	if err != nil {
		return model.NewPipelineTrigger{}, err
	}
	var schedule *model.PipelineTriggerScheduleConfig
	if req.Schedule != nil {
		schedule, err = pipelineTriggerScheduleConfigFromAPI(req.Schedule)
		if err != nil {
			return model.NewPipelineTrigger{}, err
		}
	}
	completion, err := pipelineTriggerCompletionConfigFromAPI(req.Completion)
	if err != nil {
		return model.NewPipelineTrigger{}, err
	}
	return model.NewPipelineTrigger{
		Name:             req.Name,
		Slug:             triggerSlug,
		Type:             triggerType,
		Enabled:          req.Enabled,
		PipelineSlug:     pipelineSlug,
		VersionPolicy:    versionPolicy,
		RuntimeInputKeys: req.RuntimeInputKeys,
		RetryPolicy:      retryPolicy,
		ScheduleConfig:   schedule,
		CompletionConfig: completion,
		WebhookConfig:    pipelineTriggerWebhookConfigFromAPI(req.Webhook),
	}, nil
}

func updatePipelineTriggerFromAPI(req api.UpdatePipelineTrigger) (model.UpdatePipelineTrigger, error) {
	triggerType, err := pipelineTriggerTypeFromAPI(req.Type)
	if err != nil {
		return model.UpdatePipelineTrigger{}, err
	}
	pipelineSlug, err := slug.New(req.PipelineSlug)
	if err != nil {
		return model.UpdatePipelineTrigger{}, err
	}
	versionPolicy, err := pipelineTriggerVersionPolicyFromAPI(req.VersionPolicy)
	if err != nil {
		return model.UpdatePipelineTrigger{}, err
	}
	retryPolicy, err := pipelineTriggerRetryPolicyFromAPI(req.RetryPolicy)
	if err != nil {
		return model.UpdatePipelineTrigger{}, err
	}
	var schedule *model.PipelineTriggerScheduleConfig
	if req.Schedule != nil {
		schedule, err = pipelineTriggerScheduleConfigFromAPI(req.Schedule)
		if err != nil {
			return model.UpdatePipelineTrigger{}, err
		}
	}
	completion, err := pipelineTriggerCompletionConfigFromAPI(req.Completion)
	if err != nil {
		return model.UpdatePipelineTrigger{}, err
	}
	var reviewedPin *model.PipelineTriggerReviewedPin
	if review := req.ReviewedPin; review != nil {
		reviewedPin = &model.PipelineTriggerReviewedPin{
			CompiledPlanDigest: review.CompiledPlanDigest, PreviewDigest: review.PreviewDigest, DeploymentRevision: review.DeploymentRevision,
		}
		if review.ResolutionInputs != nil {
			reviewedPin.ResolutionInputs = make(map[string]model.PipelineTriggerResolutionInput, len(*review.ResolutionInputs))
			for key, input := range *review.ResolutionInputs {
				reviewedPin.ResolutionInputs[key] = model.PipelineTriggerResolutionInput{Value: input.Value, Revision: input.Revision}
			}
		}
	}
	return model.UpdatePipelineTrigger{
		Name:             req.Name,
		Type:             triggerType,
		Enabled:          req.Enabled,
		PipelineSlug:     pipelineSlug,
		VersionPolicy:    versionPolicy,
		RuntimeInputKeys: req.RuntimeInputKeys,
		RetryPolicy:      retryPolicy,
		ScheduleConfig:   schedule,
		CompletionConfig: completion,
		WebhookConfig:    pipelineTriggerWebhookConfigFromAPI(req.Webhook),
		ReviewedPin:      reviewedPin,
	}, nil
}

func optionalAPISlug(value *api.Slug) (slug.Slug, error) {
	if value == nil {
		return "", nil
	}
	return slug.New(*value)
}

func pipelineTriggerTypeFromAPI(value api.PipelineTriggerType) (model.PipelineTriggerType, error) {
	parsed, err := model.PipelineTriggerTypeString(string(value))
	if err != nil || parsed == model.PipelineTriggerTypeUnknown {
		return model.PipelineTriggerTypeUnknown, xerror.InvalidInput(xerror.PipelineTrigger).
			Detailf("unsupported pipeline trigger type %q", value)
	}
	return parsed, nil
}

func pipelineTriggerVersionPolicyFromAPI(value api.PipelineTriggerVersionPolicy) (model.PipelineTriggerVersionPolicy, error) {
	mode, err := model.PipelineTriggerVersionPolicyModeString(string(value.Mode))
	if err != nil || mode == model.PipelineTriggerVersionPolicyModeUnknown {
		return model.PipelineTriggerVersionPolicy{}, xerror.InvalidInput(xerror.PipelineTrigger).
			Detailf("unsupported pipeline trigger version_policy mode %q", value.Mode)
	}
	return model.PipelineTriggerVersionPolicy{
		Mode:              mode,
		PinnedVersionHash: value.PinnedVersionHash,
	}, nil
}

func pipelineTriggerRetryPolicyFromAPI(value api.PipelineTriggerRetryPolicy) (model.PipelineTriggerRetryPolicy, error) {
	strategy, err := model.PipelineTriggerBackoffStrategyString(string(value.BackoffStrategy))
	if err != nil || strategy == model.PipelineTriggerBackoffStrategyUnknown {
		return model.PipelineTriggerRetryPolicy{}, xerror.InvalidInput(xerror.PipelineTrigger).
			Detailf("unsupported pipeline trigger retry backoff_strategy %q", value.BackoffStrategy)
	}
	kinds, err := pipelineTriggerRetryFailureKindsFromAPI(value.RetryableFailureKinds)
	if err != nil {
		return model.PipelineTriggerRetryPolicy{}, err
	}
	return model.PipelineTriggerRetryPolicy{
		Enabled:               value.Enabled,
		MaxAttempts:           value.MaxAttempts,
		BackoffStrategy:       strategy,
		InitialDelaySeconds:   value.InitialDelaySeconds,
		MaxDelaySeconds:       value.MaxDelaySeconds,
		Jitter:                value.Jitter != nil && *value.Jitter,
		RetryableFailureKinds: kinds,
		MaxElapsedSeconds:     value.MaxElapsedSeconds,
	}, nil
}

func pipelineTriggerRetryFailureKindsFromAPI(
	values []api.PipelineTriggerRetryFailureKind,
) ([]model.PipelineTriggerRetryFailureKind, error) {
	result := make([]model.PipelineTriggerRetryFailureKind, 0, len(values))
	for _, value := range values {
		parsed, err := model.PipelineTriggerRetryFailureKindString(string(value))
		if err != nil || parsed == model.PipelineTriggerRetryFailureKindUnknown {
			return nil, xerror.InvalidInput(xerror.PipelineTrigger).
				Detailf("unsupported pipeline trigger retryable failure kind %q", value)
		}
		result = append(result, parsed)
	}
	return result, nil
}

func pipelineTriggerScheduleConfigFromAPI(
	value *api.PipelineTriggerScheduleConfig,
) (*model.PipelineTriggerScheduleConfig, error) {
	misfirePolicy, err := model.PipelineTriggerScheduleMisfirePolicyString(string(value.MisfirePolicy))
	if err != nil || misfirePolicy == model.PipelineTriggerScheduleMisfirePolicyUnknown {
		return nil, xerror.InvalidInput(xerror.PipelineTrigger).
			Detailf("unsupported pipeline trigger schedule misfire_policy %q", value.MisfirePolicy)
	}
	config := &model.PipelineTriggerScheduleConfig{
		Cron:          value.Cron,
		Timezone:      value.Timezone,
		MisfirePolicy: misfirePolicy,
	}
	if value.PreflightLeadTime != nil {
		config.PreflightLeadTime, err = pipelineschedule.ParsePreflightLeadTime(*value.PreflightLeadTime)
		if err != nil {
			return nil, err
		}
	}
	return config, nil
}

func pipelineTriggerWebhookConfigFromAPI(value *api.PipelineWebhookConfigInput) *model.PipelineTriggerWebhookConfig {
	if value == nil {
		return nil
	}
	mappings := make([]model.PipelineWebhookInputMapping, len(value.InputMappings))
	for i, mapping := range value.InputMappings {
		mappings[i] = model.PipelineWebhookInputMapping{JSONPointer: mapping.JsonPointer, RuntimeInputKey: mapping.RuntimeInputKey}
	}
	return &model.PipelineTriggerWebhookConfig{InputMappings: mappings}
}

func pipelineTriggerToAPI(trigger *model.PipelineTrigger) api.PipelineTrigger {
	if trigger == nil {
		return api.PipelineTrigger{}
	}
	result := api.PipelineTrigger{
		Slug:               trigger.Slug.String(),
		Name:               trigger.Name,
		Type:               api.PipelineTriggerType(trigger.Type.String()),
		Enabled:            trigger.Enabled,
		Revision:           trigger.Revision,
		EnvironmentSlug:    trigger.EnvironmentSlug.String(),
		PipelineSlug:       trigger.PipelineSlug.String(),
		VersionPolicy:      pipelineTriggerResolvedVersionPolicyToAPI(trigger.VersionPolicy),
		RuntimeInputKeys:   append([]string{}, trigger.RuntimeInputKeys...),
		RetryPolicy:        pipelineTriggerRetryPolicyToAPI(trigger.RetryPolicy),
		Schedule:           pipelineTriggerScheduleConfigToAPI(trigger.ScheduleConfig),
		Completion:         pipelineTriggerCompletionConfigToAPI(trigger.CompletionConfig),
		CreatedByActorType: api.EventActorType(trigger.CreatedBy.Type.String()),
		CreatedByActorSlug: nullableSlug(trigger.CreatedBy.Slug),
		UpdatedByActorType: api.EventActorType(trigger.UpdatedBy.Type.String()),
		UpdatedByActorSlug: nullableSlug(trigger.UpdatedBy.Slug),
		DisabledAt:         nullableTimestamp(trigger.DisabledAt),
		CreatedAt:          trigger.CreatedAt,
		UpdatedAt:          trigger.UpdatedAt,
	}
	if trigger.WebhookConfig != nil {
		mappings := make([]api.PipelineWebhookInputMapping, len(trigger.WebhookConfig.InputMappings))
		for i, mapping := range trigger.WebhookConfig.InputMappings {
			mappings[i] = api.PipelineWebhookInputMapping{JsonPointer: mapping.JSONPointer, RuntimeInputKey: mapping.RuntimeInputKey}
		}
		result.Webhook = &api.PipelineWebhookConfig{ReceiverId: trigger.WebhookConfig.ReceiverID, VerificationStrategy: api.PipelineWebhookVerificationStrategy(trigger.WebhookConfig.VerificationStrategy), InputMappings: mappings, EnabledKeyVersions: append([]int{}, trigger.WebhookConfig.EnabledKeyVersions...), SecretConfigured: trigger.WebhookConfig.SecretConfigured}
	}
	return result
}

func pipelineTriggerIssuanceToAPI(trigger *model.PipelineTrigger) api.PipelineTriggerIssuanceResponse {
	result := api.PipelineTriggerIssuanceResponse{PipelineTrigger: pipelineTriggerToAPI(trigger)}
	if trigger != nil && trigger.WebhookSecret != nil {
		result.WebhookSecret = &api.PipelineWebhookSecretIssuance{KeyVersion: trigger.WebhookSecret.KeyVersion, Value: trigger.WebhookSecret.Value}
	}
	return result
}

func pipelineTriggerResolvedVersionPolicyToAPI(value model.PipelineTriggerVersionPolicy) api.PipelineTriggerResolvedVersionPolicy {
	return api.PipelineTriggerResolvedVersionPolicy{
		Mode:              api.PipelineTriggerVersionPolicyMode(value.Mode.String()),
		PinnedVersionHash: value.PinnedVersionHash,
	}
}

func pipelineTriggerRetryPolicyToAPI(value model.PipelineTriggerRetryPolicy) api.PipelineTriggerRetryPolicy {
	return api.PipelineTriggerRetryPolicy{
		Enabled:               value.Enabled,
		MaxAttempts:           value.MaxAttempts,
		BackoffStrategy:       api.PipelineTriggerBackoffStrategy(value.BackoffStrategy.String()),
		InitialDelaySeconds:   value.InitialDelaySeconds,
		MaxDelaySeconds:       value.MaxDelaySeconds,
		Jitter:                &value.Jitter,
		RetryableFailureKinds: pipelineTriggerRetryFailureKindsToAPI(value.RetryableFailureKinds),
		MaxElapsedSeconds:     value.MaxElapsedSeconds,
	}
}

func pipelineTriggerRetryFailureKindsToAPI(
	values []model.PipelineTriggerRetryFailureKind,
) []api.PipelineTriggerRetryFailureKind {
	result := make([]api.PipelineTriggerRetryFailureKind, len(values))
	for i, value := range values {
		result[i] = api.PipelineTriggerRetryFailureKind(value.String())
	}
	return result
}

func pipelineTriggerScheduleConfigToAPI(
	value *model.PipelineTriggerScheduleConfig,
) *api.PipelineTriggerScheduleConfig {
	if value == nil {
		return nil
	}
	config := &api.PipelineTriggerScheduleConfig{
		Cron:          value.Cron,
		Timezone:      value.Timezone,
		MisfirePolicy: api.PipelineTriggerScheduleMisfirePolicy(value.MisfirePolicy.String()),
	}
	if value.PreflightLeadTime != 0 {
		leadTime := value.PreflightLeadTime.String()
		config.PreflightLeadTime = &leadTime
	}
	return config
}

// pipelineScheduleFireToAPI converts a service schedule-fire diagnostic into the API shape.
func pipelineScheduleFireToAPI(fire *model.PipelineScheduleFire) api.PipelineScheduleFire {
	if fire == nil {
		return api.PipelineScheduleFire{}
	}
	return api.PipelineScheduleFire{
		FireSlug:        fire.FireSlug.String(),
		TriggerSlug:     fire.TriggerSlug.String(),
		TriggerRevision: fire.TriggerRevision,
		PipelineSlug:    fire.PipelineSlug.String(),
		ScheduledFireAt: fire.ScheduledFireAt,
		ActualFireAt:    fire.ActualFireAt,
		Status:          api.PipelineScheduleFireStatus(fire.Status.String()),
		MisfireResult:   api.PipelineScheduleFireMisfireResult(fire.MisfireResult.String()),
		RunSlug:         nullableSlug(fire.RunSlug),
		SourceEventSlug: nullableSlug(fire.SourceEventSlug),
		ErrorSummary:    fire.ErrorSummary,
		Preflight:       pipelineSchedulePreflightToAPI(fire.Preflight),
		CreatedAt:       fire.CreatedAt,
		UpdatedAt:       fire.UpdatedAt,
	}
}

func pipelineSchedulePreflightToAPI(preflight *model.PipelineSchedulePreflight) *api.PipelineSchedulePreflight {
	if preflight == nil {
		return nil
	}
	status := api.PipelineSchedulePreflightStatusPending
	if preflight.Cancelled {
		status = api.PipelineSchedulePreflightStatusCancelled
	} else if preflight.CompletedAt != nil {
		status = api.PipelineSchedulePreflightStatusSucceeded
		if len(preflight.Diagnostics) > 0 {
			status = api.PipelineSchedulePreflightStatusFailed
		}
	}
	diagnostics := make([]api.PipelineSchedulePreflightDiagnostic, len(preflight.Diagnostics))
	for i, diagnostic := range preflight.Diagnostics {
		diagnostics[i] = api.PipelineSchedulePreflightDiagnostic{
			Code: diagnostic.Code, Message: diagnostic.Message,
			DataSourceSlug: nullableSlug(diagnostic.DataSourceSlug), StepSlug: diagnostic.StepSlug,
		}
	}
	return &api.PipelineSchedulePreflight{
		TriggerRevision: preflight.TriggerRevision, PipelineSlug: preflight.PipelineSlug.String(),
		ScheduledFireAt: preflight.ScheduledFireAt, PreflightAt: preflight.PreflightAt,
		CompletedAt: preflight.CompletedAt, PipelineVersionHash: preflight.VersionHash,
		Status: status, Diagnostics: diagnostics,
	}
}

func listRequestFromPipelineTriggerParams(params api.ListPipelineTriggersParams) (model.PipelineTriggerListRequest, error) {
	req := model.PipelineTriggerListRequest{
		ListRequest: model.ListRequest{
			Limit: int(ptr.Value(params.Limit)), Cursor: ptr.Value(params.Cursor), Direction: string(ptr.Value(params.Direction)),
		},
		Enabled: params.Enabled,
	}
	if params.PipelineSlug != nil {
		pipeline, err := slug.New(*params.PipelineSlug)
		if err != nil {
			return req, apierror.ValidationFailed("Invalid pipeline slug")
		}
		req.PipelineSlug = pipeline
	}
	return req, nil
}

// listRequestFromPipelineScheduleFireParams maps fire-history paging parameters to the shared list request.
func listRequestFromPipelineScheduleFireParams(params api.ListPipelineScheduleFiresParams) model.ListRequest {
	return model.ListRequest{
		Limit:     int(ptr.Value(params.Limit)),
		Cursor:    ptr.Value(params.Cursor),
		Direction: string(ptr.Value(params.Direction)),
	}
}

func parsePipelineTriggerSlugs(
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
	pipelineTriggerSlugParam api.PipelineTriggerSlugParam,
) (slug.Slug, slug.Slug, slug.Slug, slug.Slug, error) {
	orgSlug, projectSlug, environmentSlug, err := parseOrgProjectEnvironmentSlugs(
		slugParam,
		projectSlugParam,
		environmentSlugParam,
	)
	if err != nil {
		return "", "", "", "", err
	}
	triggerSlug, err := slug.New(pipelineTriggerSlugParam)
	if err != nil {
		return "", "", "", "", apierror.ValidationFailed(fmt.Sprintf("Invalid pipeline trigger slug: %v", err))
	}
	return orgSlug, projectSlug, environmentSlug, triggerSlug, nil
}

func (s *server) canCompletionTrigger(c fiber.Ctx, org, project, env, downstream slug.Slug, config *model.PipelineTriggerCompletionConfig) error {
	if err := s.canOrg(c, org, model.Update, model.ResourcePipelineTriggers); err != nil {
		return err
	}
	if config == nil {
		return apierror.ValidationFailed("completion configuration is required")
	}
	if err := s.canPipeline(c, org, project, "", config.UpstreamPipelineSlug, model.Read); err != nil {
		return err
	}
	return s.canPipeline(c, org, project, env, downstream, model.Execute)
}

func pipelineTriggerCompletionConfigFromAPI(value *api.PipelineTriggerCompletionConfig) (*model.PipelineTriggerCompletionConfig, error) {
	if value == nil {
		return nil, nil //nolint:nilnil // Non-completion triggers omit this optional configuration.
	}
	upstream, err := slug.New(value.UpstreamPipelineSlug)
	if err != nil {
		return nil, err
	}
	condition, err := model.PipelineCompletionConditionString(string(value.Condition))
	if err != nil || condition == model.PipelineCompletionConditionUnknown {
		return nil, xerror.InvalidInput(xerror.PipelineTrigger).Detail("completion condition must be success or final_failure")
	}
	config := &model.PipelineTriggerCompletionConfig{UpstreamPipelineSlug: upstream, Condition: condition, ExecutionGrantEnabled: value.ExecutionGrantEnabled}
	if binding := value.ArtifactHandoff; binding != nil {
		sink, err := slug.New(binding.UpstreamSinkStepSlug)
		if err != nil {
			return nil, err
		}
		query, err := slug.New(binding.DownstreamQueryStepSlug)
		if err != nil {
			return nil, err
		}
		config.ArtifactHandoff = &model.PipelineArtifactHandoff{UpstreamSinkStepSlug: sink, DownstreamQueryStepSlug: query}
	}
	return config, nil
}

func pipelineTriggerCompletionConfigToAPI(value *model.PipelineTriggerCompletionConfig) *api.PipelineTriggerCompletionConfig {
	if value == nil {
		return nil
	}
	config := &api.PipelineTriggerCompletionConfig{UpstreamPipelineSlug: value.UpstreamPipelineSlug.String(), Condition: api.PipelineCompletionCondition(value.Condition.String()), ExecutionGrantEnabled: value.ExecutionGrantEnabled}
	if binding := value.ArtifactHandoff; binding != nil {
		config.ArtifactHandoff = &api.PipelineArtifactHandoff{
			UpstreamSinkStepSlug: binding.UpstreamSinkStepSlug.String(), DownstreamQueryStepSlug: binding.DownstreamQueryStepSlug.String(),
		}
	}
	return config
}

func readCompletionEndpoints(ctx context.Context, access relatedReadAccess, project slug.Slug, trigger *model.PipelineTrigger) error {
	if trigger.Type != model.PipelineTriggerTypeCompletion {
		return nil
	}
	if trigger.CompletionConfig == nil {
		return apierror.Forbidden("pipelines", "read")
	}
	for _, pipeline := range []slug.Slug{trigger.CompletionConfig.UpstreamPipelineSlug, trigger.PipelineSlug} {
		target := model.AuthorizationTarget{Kind: "pipelines", ProjectSlug: project, Slug: pipeline}
		if err := access.check(ctx, model.ResourcePipelines, target, "", ""); err != nil {
			return err
		}
	}
	return nil
}
