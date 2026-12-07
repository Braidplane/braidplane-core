package http

import (
	"context"
	"encoding/json"
	"log/slog"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

type mcpInventoryQuery struct {
	Limit  *mcpPageLimit `json:"limit"`
	Cursor *string       `json:"cursor"`
	Slug   *string       `json:"slug"`
	Email  *string       `json:"email"`
}

func prepareMCPInventoryRead(operation string, read func(context.Context, string, mcpInventoryQuery) (any, error)) func(json.RawMessage) (MCPInvocation, error) {
	return func(raw json.RawMessage) (MCPInvocation, error) {
		var args struct {
			Path struct {
				Organization string `json:"organization_slug"`
			} `json:"path"`
			Query mcpInventoryQuery `json:"query"`
		}
		if err := json.Unmarshal(raw, &args); err != nil {
			return MCPInvocation{}, err
		}
		organization := args.Path.Organization
		if organization != "" {
			if _, err := slug.New(organization); err != nil {
				return MCPInvocation{}, err
			}
		}
		return MCPInvocation{
			Action: model.Read, Resource: model.ResourceInstanceInventory,
			Execute: func(ctx context.Context, _ slug.Slug) (any, error) {
				page, err := read(ctx, organization, args.Query)
				actor := reqctx.AuditActor(ctx)
				outcome := "success"
				if err != nil {
					outcome = "error"
				}
				scope := "instance"
				attrs := []slog.Attr{
					slog.String("braidplane.event", "instance.inventory.read"), slog.String("action", operation),
					slog.String("transport", "mcp"), slog.String("outcome", outcome),
					slog.Any("actor_type", actor.Type), slog.Any("actor_slug", actor.Slug),
				}
				if organization != "" {
					scope = "organization"
					attrs = append(attrs, slog.String("target_organization_slug", organization))
				}
				attrs = append(attrs, slog.String("target_scope", scope))
				slog.LogAttrs(ctx, slog.LevelInfo, "Instance inventory access", attrs...)
				return page, err
			},
		}, nil
	}
}

func (s *server) mcpInventoryUsers(ctx context.Context, _ string, query mcpInventoryQuery) (any, error) {
	return s.listInventoryUsers(ctx, api.ListInventoryUsersParams{
		Limit: (*api.LimitParam)(query.Limit), Cursor: query.Cursor, Slug: query.Slug, Email: query.Email,
	})
}

func (s *server) mcpInventoryOrganizations(ctx context.Context, _ string, query mcpInventoryQuery) (any, error) {
	return s.listInventoryOrganizations(ctx, api.ListInventoryOrganizationsParams{
		Limit: (*api.LimitParam)(query.Limit), Cursor: query.Cursor,
	})
}

func (s *server) mcpInventoryProjects(ctx context.Context, organization string, query mcpInventoryQuery) (any, error) {
	return s.listInventoryProjects(ctx, organization, api.ListInventoryProjectsParams{
		Limit: (*api.LimitParam)(query.Limit), Cursor: query.Cursor,
	})
}

func (s *server) mcpInventoryDataSources(ctx context.Context, organization string, query mcpInventoryQuery) (any, error) {
	return s.listInventoryDataSources(ctx, organization, api.ListInventoryDataSourcesParams{
		Limit: (*api.LimitParam)(query.Limit), Cursor: query.Cursor,
	})
}

func (s *server) mcpInventoryPipelines(ctx context.Context, organization string, query mcpInventoryQuery) (any, error) {
	return s.listInventoryPipelines(ctx, organization, api.ListInventoryPipelinesParams{
		Limit: (*api.LimitParam)(query.Limit), Cursor: query.Cursor,
	})
}

func (s *server) mcpInventoryDeployments(ctx context.Context, organization string, query mcpInventoryQuery) (any, error) {
	return s.listInventoryDeployments(ctx, organization, api.ListInventoryDeploymentsParams{
		Limit: (*api.LimitParam)(query.Limit), Cursor: query.Cursor,
	})
}
