package http

import (
	"context"
	"encoding/json"
	"net/http"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/pipelinetriggersvc"
)

func prepareMCPTriggerRead[Query, Result any](s *server, raw json.RawMessage, kind string, read func(context.Context, relatedReadAccess, slug.Slug, mcpPipelineArgs[struct{}, Query]) (Result, error)) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[struct{}, Query](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourcePipelineTriggers,
		Target: model.AuthorizationTarget{Kind: kind, ProjectSlug: path.Project, EnvironmentSlug: path.Environment, Slug: path.Trigger},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			input, err := mcpAuthorizedInput(ctx)
			if err != nil {
				return nil, err
			}
			return read(ctx, relatedReadAccess{server: s, input: input}, org, args)
		},
	}, nil
}

func (s *server) prepareMCPListPipelineTriggers(raw json.RawMessage) (MCPInvocation, error) {
	type query struct {
		api.ListPipelineTriggersParams
		Limit *mcpPageLimit `json:"limit"`
	}
	return prepareMCPTriggerRead(s, raw, "project_environments", func(ctx context.Context, access relatedReadAccess, org slug.Slug, args mcpPipelineArgs[struct{}, query]) (api.PipelineTriggerListResponse, error) {
		args.Query.ListPipelineTriggersParams.Limit = (*api.LimitParam)(args.Query.Limit)
		return s.listPipelineTriggers(ctx, access, org, args.Path.Project, args.Path.Environment, args.Query.ListPipelineTriggersParams)
	})
}

func (s *server) prepareMCPGetPipelineTrigger(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPTriggerRead(s, raw, "pipeline_triggers", func(ctx context.Context, access relatedReadAccess, org slug.Slug, args mcpPipelineArgs[struct{}, struct{}]) (api.PipelineTrigger, error) {
		return s.getPipelineTrigger(ctx, access, org, args.Path.Project, args.Path.Environment, args.Path.Trigger)
	})
}

func (s *server) prepareMCPWebhookSecretRotation(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[struct{}, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	authority, ok := s.webhookSecretRotationAuthority()
	if !ok {
		return MCPInvocation{}, apierror.New(http.StatusServiceUnavailable, "WEBHOOK_ROTATION_REVIEW_UNAVAILABLE", "The first-party rotation review is unavailable")
	}
	path := args.Path
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourcePipelineTriggers,
		Target:             model.AuthorizationTarget{Kind: "pipeline_triggers", ProjectSlug: path.Project, EnvironmentSlug: path.Environment, Slug: path.Trigger},
		skipWriteAdmission: true,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			input, err := mcpAuthorizedInput(ctx)
			if err != nil {
				return nil, err
			}
			trigger, err := s.webhookSecretRotationTarget(ctx, org, path.Project, path.Environment, path.Trigger, func(target model.AuthorizationTarget) error {
				input.Action, input.Resource, input.Target = model.Execute, model.ResourcePipelines, target
				_, err := s.authorizeRequest(ctx, input, false)
				return err
			})
			if err != nil {
				return nil, err
			}
			if pipelinetriggersvc.WebhookSecretRotationETag(trigger) == "" {
				return nil, pipelinetriggersvc.ErrInvalidPipelineTriggerInput.Detail("webhook secret rotation requires a webhook trigger")
			}
			return webhookSecretRotationReview(authority, org, path.Project, path.Environment, path.Trigger, trigger.PipelineSlug), nil
		},
	}, nil
}

type mcpTriggerRetryPolicy struct {
	api.PipelineTriggerRetryPolicy

	MaxAttempts         mcpInteger  `json:"max_attempts"`
	InitialDelaySeconds mcpInteger  `json:"initial_delay_seconds"`
	MaxDelaySeconds     mcpInteger  `json:"max_delay_seconds"`
	MaxElapsedSeconds   *mcpInteger `json:"max_elapsed_seconds"`
}

func (policy mcpTriggerRetryPolicy) api() api.PipelineTriggerRetryPolicy {
	out := policy.PipelineTriggerRetryPolicy
	// The MCP request schema bounds these values well within a signed 32-bit int.
	out.MaxAttempts = int(policy.MaxAttempts)
	out.InitialDelaySeconds = int(policy.InitialDelaySeconds)
	out.MaxDelaySeconds = int(policy.MaxDelaySeconds)
	if policy.MaxElapsedSeconds != nil {
		out.MaxElapsedSeconds = new(int(*policy.MaxElapsedSeconds))
	}
	return out
}

func delegatedTriggerToolSchema(raw json.RawMessage, operation string) (json.RawMessage, error) {
	var schema map[string]json.RawMessage
	if err := json.Unmarshal(raw, &schema); err != nil {
		return nil, err
	}

	enabled := `{"const":"schedule"}`
	if operation == "updatePipelineTrigger" {
		enabled = `{"enum":["schedule","webhook"]}`
	}
	const activation = `,{"required":["completion"],"properties":{
		"type":{"const":"completion"},"enabled":{"const":true},
		"completion":{"required":["execution_grant_enabled"],"properties":{"execution_grant_enabled":{"const":true}}}
	}}`
	schema["allOf"] = json.RawMessage(`[{"properties":{"body":{"anyOf":[
		{"anyOf":[
			{"required":["type"],"properties":{"type":` + enabled + `}},
			{"properties":{"enabled":{"const":false}}}
		],"properties":{"completion":{"properties":{"execution_grant_enabled":{"const":false}}}}}` + activation + `
	]}}}]`)
	return json.Marshal(schema)
}

func (s *server) prepareMCPUpdatePipelineTrigger(raw json.RawMessage) (MCPInvocation, error) {
	type reviewedPin struct {
		api.PipelineTriggerReviewedPin
		DeploymentRevision mcpInteger `json:"deployment_revision"`
	}
	type body struct {
		api.UpdatePipelineTrigger
		RetryPolicy mcpTriggerRetryPolicy `json:"retry_policy"`
		ReviewedPin *reviewedPin          `json:"reviewed_pin"`
	}
	args, err := parseMCPPipelineArgs[body, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	args.Body.UpdatePipelineTrigger.RetryPolicy = args.Body.RetryPolicy.api()
	if review := args.Body.ReviewedPin; review != nil {
		review.PipelineTriggerReviewedPin.DeploymentRevision = int64(review.DeploymentRevision)
		args.Body.UpdatePipelineTrigger.ReviewedPin = &review.PipelineTriggerReviewedPin
	}
	update, err := updatePipelineTriggerFromAPI(args.Body.UpdatePipelineTrigger)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourcePipelineTriggers,
		Target: model.AuthorizationTarget{Kind: "pipeline_triggers", ProjectSlug: path.Project, EnvironmentSlug: path.Environment, Slug: path.Trigger},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			input, err := mcpAuthorizedInput(ctx)
			if err != nil {
				return nil, err
			}
			ctx, err = s.authorizeDelegatedTriggerDefinition(ctx, input, path.Project, path.Environment, update.PipelineSlug, update.CompletionConfig)
			if err != nil {
				return nil, err
			}
			ctx, err = s.authorizeReviewedTriggerPin(ctx, input, path.Project, update)
			if err != nil {
				return nil, err
			}
			trigger, err := s.pipelineTriggersService.UpdatePipelineTrigger(ctx, org, path.Project, path.Environment, path.Trigger, update, reqctx.AuditActor(ctx))
			if err != nil {
				return nil, err
			}
			return pipelineTriggerToAPI(trigger), nil
		},
	}, nil
}

func (s *server) prepareMCPCreatePipelineTrigger(raw json.RawMessage) (MCPInvocation, error) {
	type body struct {
		api.NewPipelineTrigger
		RetryPolicy mcpTriggerRetryPolicy `json:"retry_policy"`
	}
	args, err := parseMCPPipelineArgs[body, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	args.Body.NewPipelineTrigger.RetryPolicy = args.Body.RetryPolicy.api()
	definition, err := newPipelineTriggerFromAPI(args.Body.NewPipelineTrigger)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return MCPInvocation{
		Action: model.Create, Resource: model.ResourcePipelineTriggers,
		Target: model.AuthorizationTarget{Kind: "project_environments", ProjectSlug: path.Project, EnvironmentSlug: path.Environment},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			input, err := mcpAuthorizedInput(ctx)
			if err != nil {
				return nil, err
			}
			ctx, err = s.authorizeDelegatedTriggerDefinition(ctx, input, path.Project, path.Environment, definition.PipelineSlug, definition.CompletionConfig)
			if err != nil {
				return nil, err
			}
			trigger, err := s.pipelineTriggersService.CreatePipelineTrigger(ctx, org, path.Project, path.Environment, definition, reqctx.AuditActor(ctx))
			if err != nil {
				return nil, err
			}
			return api.PipelineTriggerIssuanceResponse{PipelineTrigger: pipelineTriggerToAPI(trigger)}, nil
		},
	}, nil
}

func (s *server) prepareMCPDeletePipelineTrigger(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[struct{}, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return MCPInvocation{
		Action: model.Delete, Resource: model.ResourcePipelineTriggers,
		Target: model.AuthorizationTarget{Kind: "pipeline_triggers", ProjectSlug: path.Project, EnvironmentSlug: path.Environment, Slug: path.Trigger},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return struct{}{}, s.pipelineTriggersService.DeletePipelineTrigger(ctx, org, path.Project, path.Environment, path.Trigger, reqctx.AuditActor(ctx))
		},
	}, nil
}

func (s *server) prepareMCPListPipelineScheduleFires(raw json.RawMessage) (MCPInvocation, error) {
	type query struct {
		api.ListPipelineScheduleFiresParams
		Limit *mcpPageLimit `json:"limit"`
	}
	args, err := parseMCPPipelineArgs[struct{}, query](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourcePipelineTriggers, CheckPurpose: "schedule_history",
		Target: model.AuthorizationTarget{Kind: "pipeline_triggers", ProjectSlug: path.Project, EnvironmentSlug: path.Environment, Slug: path.Trigger},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			args.Query.ListPipelineScheduleFiresParams.Limit = (*api.LimitParam)(args.Query.Limit)
			return s.listPipelineScheduleFires(ctx, org, path.Project, path.Environment, path.Trigger, args.Query.ListPipelineScheduleFiresParams)
		},
	}, nil
}

func (s *server) prepareMCPListPipelineWebhookDeliveries(raw json.RawMessage) (MCPInvocation, error) {
	type query struct {
		api.ListPipelineWebhookDeliveriesParams
		Limit *mcpPageLimit `json:"limit"`
	}
	return prepareMCPTriggerRead(s, raw, "pipeline_triggers", func(ctx context.Context, access relatedReadAccess, org slug.Slug, args mcpPipelineArgs[struct{}, query]) (api.PipelineWebhookDeliveryListResponse, error) {
		args.Query.ListPipelineWebhookDeliveriesParams.Limit = (*api.LimitParam)(args.Query.Limit)
		return s.listPipelineWebhookDeliveries(ctx, access, org, args.Path.Project, args.Path.Environment, args.Path.Trigger, args.Query.ListPipelineWebhookDeliveriesParams)
	})
}

type mcpWebhookReplayReceipt struct {
	DeliveryID    string                            `json:"delivery_id"`
	TriggerSlug   slug.Slug                         `json:"trigger_slug"`
	PipelineSlug  slug.Slug                         `json:"pipeline_slug"`
	AttemptNumber int                               `json:"attempt_number"`
	Status        api.PipelineWebhookDeliveryStatus `json:"status"`
}

func (s *server) prepareMCPReplayPipelineWebhookDelivery(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[struct{}, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourcePipelineTriggers,
		Target: model.AuthorizationTarget{Kind: "webhook_deliveries", ProjectSlug: path.Project, EnvironmentSlug: path.Environment, Slug: slug.Slug(path.Delivery), ParentSlug: path.Trigger},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			input, err := mcpAuthorizedInput(ctx)
			if err != nil {
				return nil, err
			}
			delivery, err := s.replayPipelineWebhookDelivery(ctx, org, path.Project, path.Environment, path.Trigger, path.Delivery, func(ctx context.Context, pipeline slug.Slug) (context.Context, error) {
				input.Action, input.Resource = model.Execute, model.ResourcePipelines
				input.Target = model.AuthorizationTarget{Kind: "deployed_pipelines", ProjectSlug: path.Project, EnvironmentSlug: path.Environment, Slug: pipeline}
				return s.authorizeRequest(ctx, input, true)
			})
			if err != nil {
				return nil, err
			}
			return mcpWebhookReplayReceipt{
				DeliveryID: delivery.DeliveryID, TriggerSlug: delivery.TriggerSlug, PipelineSlug: delivery.PipelineSlug,
				AttemptNumber: delivery.AttemptNumber, Status: api.PipelineWebhookDeliveryStatus(delivery.Status),
			}, nil
		},
	}, nil
}

func (s *server) prepareMCPGetPipelineWebhookDelivery(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[struct{}, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourcePipelineTriggers,
		Target: model.AuthorizationTarget{Kind: "webhook_deliveries", ProjectSlug: path.Project, EnvironmentSlug: path.Environment, Slug: slug.Slug(path.Delivery), ParentSlug: path.Trigger},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.getPipelineWebhookDelivery(ctx, org, path.Project, path.Environment, path.Trigger, path.Delivery)
		},
	}, nil
}
