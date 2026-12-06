package http

import (
	"cmp"
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/notificationsvc"
)

func prepareMCPAlertRead[Query, Result any](raw json.RawMessage, resource model.Resource, read func(context.Context, notificationsvc.AlertManagementPrincipal, slug.Slug, slug.Slug, Query) (Result, error)) (MCPInvocation, error) {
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
		Action: model.Read, Resource: resource, Target: target,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			principal, err := mcpAlertManagementPrincipal(ctx)
			if err != nil {
				return nil, err
			}
			return read(ctx, principal, org, selected, args.Query)
		},
	}, nil
}

func (s *server) prepareMCPListAlertDestinations(raw json.RawMessage) (MCPInvocation, error) {
	type pagedQuery struct {
		api.ListAlertDestinationsParams
		Limit *mcpPageLimit `json:"limit"`
	}
	return prepareMCPAlertRead(raw, model.ResourceAlertDestinations, func(ctx context.Context, principal notificationsvc.AlertManagementPrincipal, org, _ slug.Slug, query pagedQuery) (api.AlertDestinationListResponse, error) {
		query.ListAlertDestinationsParams.Limit = (*api.LimitParam)(query.Limit)
		return s.listAlertDestinations(ctx, principal, org, query.ListAlertDestinationsParams)
	})
}

func (s *server) prepareMCPGetAlertDestination(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPAlertRead(raw, model.ResourceAlertDestinations, func(ctx context.Context, principal notificationsvc.AlertManagementPrincipal, org, destination slug.Slug, _ struct{}) (api.AlertDestination, error) {
		return s.getAlertDestination(ctx, principal, org, destination)
	})
}

func (s *server) prepareMCPListAlertPolicies(raw json.RawMessage) (MCPInvocation, error) {
	type pagedQuery struct {
		api.ListAlertPoliciesParams
		Limit *mcpPageLimit `json:"limit"`
	}
	return prepareMCPAlertRead(raw, model.ResourceAlertPolicies, func(ctx context.Context, principal notificationsvc.AlertManagementPrincipal, org, _ slug.Slug, query pagedQuery) (api.AlertPolicyListResponse, error) {
		query.ListAlertPoliciesParams.Limit = (*api.LimitParam)(query.Limit)
		return s.listAlertPolicies(ctx, principal, org, query.ListAlertPoliciesParams)
	})
}

func (s *server) prepareMCPGetAlertPolicy(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPAlertRead(raw, model.ResourceAlertPolicies, func(ctx context.Context, principal notificationsvc.AlertManagementPrincipal, org, policy slug.Slug, _ struct{}) (api.AlertPolicy, error) {
		return s.getAlertPolicy(ctx, principal, org, policy)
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
