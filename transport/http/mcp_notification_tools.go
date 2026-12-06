package http

import (
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/notificationsvc"
)

type mcpNotificationArgs[Query any] struct {
	Path struct {
		Notification string `json:"notification_slug"`
	} `json:"path"`
	Query Query `json:"query"`
}

func prepareMCPNotification[Query, Result any](raw json.RawMessage, action model.Action, run func(context.Context, slug.Slug, slug.Slug, Query) (Result, error)) (MCPInvocation, error) {
	var args mcpNotificationArgs[Query]
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	var notification slug.Slug
	var target model.AuthorizationTarget
	if args.Path.Notification != "" {
		value, err := slug.New(args.Path.Notification)
		if err != nil {
			return MCPInvocation{}, err
		}
		notification = value
		target = model.AuthorizationTarget{Kind: "notifications", Slug: notification}
	}
	return MCPInvocation{
		Action: action, Resource: model.ResourceNotifications, Target: target,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return run(ctx, org, notification, args.Query)
		},
	}, nil
}

func (s *server) prepareMCPListNotifications(raw json.RawMessage) (MCPInvocation, error) {
	type query struct {
		api.ListNotificationsParams
		Limit *mcpPageLimit `json:"limit"`
	}
	return prepareMCPNotification(raw, model.Read, func(ctx context.Context, org, _ slug.Slug, args query) (api.NotificationListResponse, error) {
		args.ListNotificationsParams.Limit = (*api.LimitParam)(args.Limit)
		return s.listNotifications(ctx, org, args.ListNotificationsParams)
	})
}

func (s *server) prepareMCPGetNotification(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPNotification(raw, model.Read, func(ctx context.Context, org, notification slug.Slug, _ struct{}) (api.NotificationRecord, error) {
		return s.getNotification(ctx, org, notification)
	})
}

func (s *server) prepareMCPListNotificationDeliveryAttempts(raw json.RawMessage) (MCPInvocation, error) {
	type query struct {
		api.ListNotificationDeliveryAttemptsParams
		Limit *mcpPageLimit `json:"limit"`
	}
	return prepareMCPNotification(raw, model.Read, func(ctx context.Context, org, notification slug.Slug, args query) (api.AlertDeliveryAttemptListResponse, error) {
		args.ListNotificationDeliveryAttemptsParams.Limit = (*api.LimitParam)(args.Limit)
		return s.listNotificationDeliveryAttempts(ctx, org, notification, args.ListNotificationDeliveryAttemptsParams)
	})
}

func (s *server) prepareMCPListAlertDeliveryAttempts(raw json.RawMessage) (MCPInvocation, error) {
	type query struct {
		api.ListAlertDeliveryAttemptsParams
		LimitPerNotification *mcpInteger `json:"limit_per_notification"`
	}
	return prepareMCPNotification(raw, model.Read, func(ctx context.Context, org, _ slug.Slug, args query) (api.AlertDeliveryAttemptListResponse, error) {
		if args.LimitPerNotification != nil {
			args.ListAlertDeliveryAttemptsParams.LimitPerNotification = new(int(*args.LimitPerNotification))
		}
		return s.listAlertDeliveryAttempts(ctx, org, args.ListAlertDeliveryAttemptsParams)
	})
}

func (s *server) prepareMCPNotificationLifecycle(raw json.RawMessage, change notificationLifecycleAction) (MCPInvocation, error) {
	return prepareMCPNotification(raw, model.Update, func(ctx context.Context, org, notification slug.Slug, _ struct{}) (api.NotificationRecord, error) {
		principal, err := mcpAlertManagementPrincipal(ctx)
		if err != nil {
			return api.NotificationRecord{}, err
		}
		return s.applyNotificationLifecycle(ctx, principal, org, notification, change)
	})
}

func (s *server) prepareMCPAcknowledgeNotification(raw json.RawMessage) (MCPInvocation, error) {
	return s.prepareMCPNotificationLifecycle(raw, notificationsvc.Service.AcknowledgeNotification)
}

func (s *server) prepareMCPResolveNotification(raw json.RawMessage) (MCPInvocation, error) {
	return s.prepareMCPNotificationLifecycle(raw, notificationsvc.Service.ResolveNotification)
}

func mcpAlertManagementPrincipal(ctx context.Context) (notificationsvc.AlertManagementPrincipal, error) {
	input, err := mcpAuthorizedInput(ctx)
	if err != nil {
		return notificationsvc.AlertManagementPrincipal{}, err
	}
	return notificationsvc.AlertManagementPrincipal{
		UserSlug: input.UserSlug, APIKeySlug: input.APIKeySlug, APIKeyOrgSlug: *input.OrgSlug, APIKeyRoleSlug: input.APIKeyRoleSlug,
	}, nil
}
