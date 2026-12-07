package http

import (
	"cmp"
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/notificationsvc"
)

func prepareMCPAlertOperation[Query, Result any](raw json.RawMessage, action model.Action, resource model.Resource, execute func(context.Context, notificationsvc.AlertManagementPrincipal, slug.Slug, slug.Slug, Query) (Result, error)) (MCPInvocation, error) {
	var args struct {
		Path struct {
			Destination string `json:"alert_destination_slug"`
			Policy      string `json:"alert_policy_slug"`
		} `json:"path"`
		Query Query `json:"query"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	var selected slug.Slug
	var target model.AuthorizationTarget
	if rawSlug := cmp.Or(args.Path.Destination, args.Path.Policy); rawSlug != "" {
		value, err := slug.New(rawSlug)
		if err != nil {
			return MCPInvocation{}, err
		}
		selected = value
		target = model.AuthorizationTarget{Kind: resource.String(), Slug: selected}
	}
	return MCPInvocation{
		Action: action, Resource: resource, Target: target,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			principal, err := mcpAlertManagementPrincipal(ctx)
			if err != nil {
				return nil, err
			}
			return execute(ctx, principal, org, selected, args.Query)
		},
	}, nil
}

func (s *server) prepareMCPListAlertDestinations(raw json.RawMessage) (MCPInvocation, error) {
	type pagedQuery struct {
		api.ListAlertDestinationsParams
		Limit *mcpPageLimit `json:"limit"`
	}
	return prepareMCPAlertOperation(raw, model.Read, model.ResourceAlertDestinations, func(ctx context.Context, principal notificationsvc.AlertManagementPrincipal, org, _ slug.Slug, query pagedQuery) (api.AlertDestinationListResponse, error) {
		query.ListAlertDestinationsParams.Limit = (*api.LimitParam)(query.Limit)
		return s.listAlertDestinations(ctx, principal, org, query.ListAlertDestinationsParams)
	})
}

func (s *server) prepareMCPCreateAlertDestination(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Body api.NewAlertDestination `json:"body"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	params, err := toCreateAlertDestinationParams("", args.Body)
	if err != nil {
		return MCPInvocation{}, err
	}
	checks, err := mcpAlertDestinationConnectionChecks(params.Type, params.NonSecretConfig)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Create, Resource: model.ResourceAlertDestinations, AdditionalChecks: checks,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			principal, err := mcpAlertManagementPrincipal(ctx)
			if err != nil {
				return nil, err
			}
			params.OrgSlug = org
			return s.createAlertDestination(ctx, principal, params)
		},
	}, nil
}

func (s *server) prepareMCPUpdateAlertDestination(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path struct {
			Destination string `json:"alert_destination_slug"`
		} `json:"path"`
		Body api.UpdateAlertDestination `json:"body"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	destination, err := slug.New(args.Path.Destination)
	if err != nil {
		return MCPInvocation{}, err
	}
	params, err := toUpdateAlertDestinationParams("", destination, args.Body)
	if err != nil {
		return MCPInvocation{}, err
	}
	checks, err := mcpAlertDestinationConnectionChecks(params.Type, params.NonSecretConfig)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceAlertDestinations, AdditionalChecks: checks,
		Target: model.AuthorizationTarget{Kind: "alert_destinations", Slug: destination},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			principal, err := mcpAlertManagementPrincipal(ctx)
			if err != nil {
				return nil, err
			}
			params.OrgSlug = org
			return s.updateAlertDestination(ctx, principal, params)
		},
	}, nil
}

func mcpAlertDestinationConnectionChecks(destinationType model.AlertDestinationType, config map[string]any) ([]MCPAdditionalCheck, error) {
	if destinationType != model.AlertDestinationTypeSlack {
		return nil, nil
	}
	target, err := alertDestinationConnectionTarget(config)
	if err != nil {
		return nil, err
	}
	return []MCPAdditionalCheck{{Action: model.Read, Target: target, SkipWriteAdmission: true}}, nil
}

func (s *server) prepareMCPGetAlertDestination(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPAlertOperation(raw, model.Read, model.ResourceAlertDestinations, func(ctx context.Context, principal notificationsvc.AlertManagementPrincipal, org, destination slug.Slug, _ struct{}) (api.AlertDestination, error) {
		return s.getAlertDestination(ctx, principal, org, destination)
	})
}

type mcpAlertTestReceipt struct {
	Status               string                     `json:"status"`
	DestinationSlug      slug.Slug                  `json:"destination_slug"`
	DestinationType      model.AlertDestinationType `json:"destination_type"`
	RecipientCount       int                        `json:"recipient_count"`
	DiagnosticsPersisted bool                       `json:"diagnostics_persisted"`
}

func (s *server) prepareMCPDeleteAlertDestination(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPAlertOperation(raw, model.Delete, model.ResourceAlertDestinations, func(ctx context.Context, principal notificationsvc.AlertManagementPrincipal, org, selected slug.Slug, _ struct{}) (struct{}, error) {
		return struct{}{}, s.notificationsService.DeleteAlertDestination(ctx, principal, org, selected)
	})
}

func (s *server) prepareMCPTestAlertDestination(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPAlertOperation(raw, model.Update, model.ResourceAlertDestinations, func(ctx context.Context, principal notificationsvc.AlertManagementPrincipal, org, destination slug.Slug, _ struct{}) (mcpAlertTestReceipt, error) {
		if err := chargeMCPOrganizationAbuseControl(ctx, org.String(), "notification.delivery_test"); err != nil {
			return mcpAlertTestReceipt{}, err
		}
		result, err := s.testAlertDestination(ctx, principal, org, destination)
		if err != nil {
			return mcpAlertTestReceipt{}, err
		}
		return mcpAlertTestReceipt{
			Status:               "accepted",
			DestinationSlug:      result.DestinationSlug,
			DestinationType:      result.DestinationType,
			RecipientCount:       result.RecipientCount,
			DiagnosticsPersisted: result.DiagnosticsPersisted,
		}, nil
	})
}

func (s *server) prepareMCPListAlertPolicies(raw json.RawMessage) (MCPInvocation, error) {
	type pagedQuery struct {
		api.ListAlertPoliciesParams
		Limit *mcpPageLimit `json:"limit"`
	}
	return prepareMCPAlertOperation(raw, model.Read, model.ResourceAlertPolicies, func(ctx context.Context, principal notificationsvc.AlertManagementPrincipal, org, _ slug.Slug, query pagedQuery) (api.AlertPolicyListResponse, error) {
		query.ListAlertPoliciesParams.Limit = (*api.LimitParam)(query.Limit)
		return s.listAlertPolicies(ctx, principal, org, query.ListAlertPoliciesParams)
	})
}

func (s *server) prepareMCPGetAlertPolicy(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPAlertOperation(raw, model.Read, model.ResourceAlertPolicies, func(ctx context.Context, principal notificationsvc.AlertManagementPrincipal, org, policy slug.Slug, _ struct{}) (api.AlertPolicy, error) {
		return s.getAlertPolicy(ctx, principal, org, policy)
	})
}

func (s *server) prepareMCPCreateAlertPolicy(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Body api.NewAlertPolicy `json:"body"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	params, err := toCreateAlertPolicyParams("", args.Body)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Create, Resource: model.ResourceAlertPolicies,
		Target:           alertPolicyScopeTarget(params.ProjectSlug, params.EnvironmentSlug),
		AdditionalChecks: mcpAlertPolicyDestinationChecks(params.DestinationSlugs),
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			principal, err := mcpAlertManagementPrincipal(ctx)
			if err != nil {
				return nil, err
			}
			params.OrgSlug = org
			policy, err := s.notificationsService.CreateAlertPolicy(ctx, principal, params)
			if err != nil {
				return nil, err
			}
			return toAPIAlertPolicy(policy), nil
		},
	}, nil
}

func (s *server) prepareMCPUpdateAlertPolicy(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path struct {
			Policy string `json:"alert_policy_slug"`
		} `json:"path"`
		Body api.UpdateAlertPolicy `json:"body"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	policySlug, err := slug.New(args.Path.Policy)
	if err != nil {
		return MCPInvocation{}, err
	}
	params, err := toUpdateAlertPolicyParams("", policySlug, args.Body)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceAlertPolicies,
		Target:           model.AuthorizationTarget{Kind: "alert_policies", Slug: policySlug},
		AdditionalChecks: mcpAlertPolicyDestinationChecks(params.DestinationSlugs),
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			principal, err := mcpAlertManagementPrincipal(ctx)
			if err != nil {
				return nil, err
			}
			existing, err := s.notificationsService.GetAlertPolicy(ctx, principal, org, policySlug)
			if err != nil {
				return nil, err
			}
			parent := alertPolicyScopeTarget(params.ProjectSlug, params.EnvironmentSlug)
			if parent != alertPolicyScopeTarget(existing.ProjectSlug, existing.EnvironmentSlug) {
				input, err := mcpAuthorizedInput(ctx)
				if err != nil {
					return nil, err
				}
				input.Target, input.CheckPurpose = parent, "new_parent"
				ctx, err = s.authorizeRequest(ctx, input, true)
				if err != nil {
					return nil, err
				}
			}
			params.OrgSlug = org
			policy, err := s.notificationsService.UpdateAlertPolicy(ctx, principal, params)
			if err != nil {
				return nil, err
			}
			return toAPIAlertPolicy(policy), nil
		},
	}, nil
}

func mcpAlertPolicyDestinationChecks(destinations []slug.Slug) []MCPAdditionalCheck {
	checks := make([]MCPAdditionalCheck, 0, len(destinations))
	for _, destination := range destinations {
		checks = append(checks, MCPAdditionalCheck{
			Action: model.Read, Resource: model.ResourceAlertDestinations,
			Target: model.AuthorizationTarget{Kind: "alert_destinations", Slug: destination},
		})
	}
	return checks
}

func (s *server) prepareMCPDeleteAlertPolicy(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPAlertOperation(raw, model.Delete, model.ResourceAlertPolicies, func(ctx context.Context, principal notificationsvc.AlertManagementPrincipal, org, selected slug.Slug, _ struct{}) (struct{}, error) {
		return struct{}{}, s.notificationsService.DeleteAlertPolicy(ctx, principal, org, selected)
	})
}

func (s *server) prepareMCPListAlertPolicySourceMetadata(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Query api.ListAlertPolicySourceMetadataParams `json:"query"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	filters, err := toSourceMetadataFilters(args.Query)
	if err != nil {
		return MCPInvocation{}, err
	}
	invocation := MCPInvocation{
		Action: model.Read, Resource: model.ResourceAlertPolicies,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.listAlertPolicySourceMetadata(ctx, org, filters)
		},
	}
	if filters.SourceKind != nil {
		invocation.AdditionalChecks = []MCPAdditionalCheck{{Resource: model.ResourceEvents}}
	}
	return invocation, nil
}

func (s *server) prepareMCPListNotificationConnections(_ json.RawMessage) (MCPInvocation, error) {
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceAlertDestinations,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			connections, err := s.listNotificationConnections(ctx, org)
			return struct {
				Connections []api.NotificationConnection `json:"connections"`
			}{connections}, err
		},
	}, nil
}

func (s *server) prepareMCPCreateNotificationConnection(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Body api.NewNotificationConnection `json:"body"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Create, Resource: model.ResourceAlertDestinations,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			if err := chargeMCPOrganizationAbuseControl(ctx, org.String(), "credential.mutation"); err != nil {
				return nil, err
			}
			return s.createNotificationConnection(ctx, org, reqctx.AuditActor(ctx), args.Body)
		},
	}, nil
}

func (s *server) prepareMCPDisconnectNotificationConnection(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path struct {
			Connection string `json:"notification_connection_slug"`
		} `json:"path"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	connection, err := slug.New(args.Path.Connection)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceAlertDestinations,
		Target: model.AuthorizationTarget{Kind: "notification_connections", Slug: connection},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			if err := chargeMCPOrganizationAbuseControl(ctx, org.String(), "credential.mutation"); err != nil {
				return nil, err
			}
			return s.disconnectNotificationConnection(ctx, org, connection, reqctx.AuditActor(ctx))
		},
	}, nil
}
