package http

import (
	"context"
	"log/slog"
	"strings"

	"github.com/gofiber/fiber/v3"
	"github.com/gofiber/fiber/v3/middleware/session"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/inventorysvc"
)

// WithInventoryService sets the inventory service before the handlers are registered.
func (s *server) WithInventoryService(service *inventorysvc.Service) *Server {
	s.inventoryService = service
	return s
}

func (s *server) ListInventoryUsers(c fiber.Ctx, params api.ListInventoryUsersParams) error {
	if err := s.canReadInventory(c); err != nil {
		return err
	}
	page, err := s.listInventoryUsers(c.Context(), params)
	if err != nil {
		return err
	}
	return c.JSON(page)
}

func (s *server) listInventoryUsers(ctx context.Context, params api.ListInventoryUsersParams) (api.InventoryUserPage, error) {
	after, err := inventorySlug(params.Cursor)
	if err != nil {
		return api.InventoryUserPage{}, apierror.ValidationFailed("Invalid inventory cursor")
	}
	user, err := inventorySlug(params.Slug)
	if err != nil {
		return api.InventoryUserPage{}, apierror.ValidationFailed("Invalid user slug")
	}
	page, err := s.inventoryService.Users(ctx, inventoryLimit(params.Limit), after, user, params.Email)
	if err != nil {
		return api.InventoryUserPage{}, mapServiceErrorContext(ctx, err)
	}
	items := make([]api.InventoryUser, 0, len(page.Items))
	for _, row := range page.Items {
		items = append(items, api.InventoryUser{
			Slug: row.Slug.String(), Name: row.FullName, Role: row.Role,
			Verified: row.Verified.Bool, CreatedAt: row.CreatedAt.Time.UTC(),
		})
	}
	return api.InventoryUserPage{Items: items, NextCursor: page.NextCursor}, nil
}

func (s *server) ListInventoryOrganizations(c fiber.Ctx, params api.ListInventoryOrganizationsParams) error {
	if err := s.canReadInventory(c); err != nil {
		return err
	}
	page, err := s.listInventoryOrganizations(c.Context(), params)
	if err != nil {
		return err
	}
	return c.JSON(page)
}

func (s *server) listInventoryOrganizations(ctx context.Context, params api.ListInventoryOrganizationsParams) (api.InventoryOrganizationPage, error) {
	after, err := inventorySlug(params.Cursor)
	if err != nil {
		return api.InventoryOrganizationPage{}, apierror.ValidationFailed("Invalid inventory cursor")
	}
	page, err := s.inventoryService.Organizations(ctx, inventoryLimit(params.Limit), after)
	if err != nil {
		return api.InventoryOrganizationPage{}, mapServiceErrorContext(ctx, err)
	}
	items := make([]api.InventoryOrganization, 0, len(page.Items))
	for _, row := range page.Items {
		items = append(items, api.InventoryOrganization{
			Slug: row.Slug.String(), Name: row.Name, CreatedAt: row.CreatedAt.Time.UTC(),
		})
	}
	return api.InventoryOrganizationPage{Items: items, NextCursor: page.NextCursor}, nil
}

func (s *server) ListInventoryProjects(c fiber.Ctx, organization api.InventoryOrganizationSlugParam, params api.ListInventoryProjectsParams) error {
	if err := s.canReadInventory(c); err != nil {
		return err
	}
	page, err := s.listInventoryProjects(c.Context(), organization, params)
	if err != nil {
		return err
	}
	return c.JSON(page)
}

func (s *server) listInventoryProjects(ctx context.Context, organization string, params api.ListInventoryProjectsParams) (api.InventoryProjectPage, error) {
	org, after, err := parseInventoryResourceRequest(organization, params.Cursor, 1)
	if err != nil {
		return api.InventoryProjectPage{}, err
	}
	page, err := s.inventoryService.Projects(ctx, org, inventoryLimit(params.Limit), after[0])
	if err != nil {
		return api.InventoryProjectPage{}, mapServiceErrorContext(ctx, err)
	}
	items := make([]api.InventoryProject, 0, len(page.Items))
	for _, row := range page.Items {
		items = append(items, api.InventoryProject{Slug: row.Slug.String(), Name: row.Name, CreatedAt: row.CreatedAt.Time.UTC()})
	}
	return api.InventoryProjectPage{Items: items, NextCursor: page.NextCursor}, nil
}

func (s *server) ListInventoryDataSources(c fiber.Ctx, organization api.InventoryOrganizationSlugParam, params api.ListInventoryDataSourcesParams) error {
	if err := s.canReadInventory(c); err != nil {
		return err
	}
	page, err := s.listInventoryDataSources(c.Context(), organization, params)
	if err != nil {
		return err
	}
	return c.JSON(page)
}

func (s *server) listInventoryDataSources(ctx context.Context, organization string, params api.ListInventoryDataSourcesParams) (api.InventoryDataSourcePage, error) {
	org, after, err := parseInventoryResourceRequest(organization, params.Cursor, 1)
	if err != nil {
		return api.InventoryDataSourcePage{}, err
	}
	page, err := s.inventoryService.DataSources(ctx, org, inventoryLimit(params.Limit), after[0])
	if err != nil {
		return api.InventoryDataSourcePage{}, mapServiceErrorContext(ctx, err)
	}
	items := make([]api.InventoryDataSource, 0, len(page.Items))
	for _, row := range page.Items {
		items = append(items, api.InventoryDataSource{
			Slug: row.Slug.String(), Name: row.Name, Type: row.Type, Active: row.IsActive, SchemaImportStatus: row.SchemaImportStatus,
		})
	}
	return api.InventoryDataSourcePage{Items: items, NextCursor: page.NextCursor}, nil
}

func (s *server) ListInventoryPipelines(c fiber.Ctx, organization api.InventoryOrganizationSlugParam, params api.ListInventoryPipelinesParams) error {
	if err := s.canReadInventory(c); err != nil {
		return err
	}
	page, err := s.listInventoryPipelines(c.Context(), organization, params)
	if err != nil {
		return err
	}
	return c.JSON(page)
}

func (s *server) listInventoryPipelines(ctx context.Context, organization string, params api.ListInventoryPipelinesParams) (api.InventoryPipelinePage, error) {
	org, after, err := parseInventoryResourceRequest(organization, params.Cursor, 2)
	if err != nil {
		return api.InventoryPipelinePage{}, err
	}
	page, err := s.inventoryService.Pipelines(ctx, org, inventoryLimit(params.Limit), after[0], after[1])
	if err != nil {
		return api.InventoryPipelinePage{}, mapServiceErrorContext(ctx, err)
	}
	items := make([]api.InventoryPipeline, 0, len(page.Items))
	for _, row := range page.Items {
		items = append(items, api.InventoryPipeline{
			ProjectSlug: row.ProjectSlug.String(), Slug: row.Slug.String(), Name: row.Name, SyncStatus: row.SyncStatus,
		})
	}
	return api.InventoryPipelinePage{Items: items, NextCursor: page.NextCursor}, nil
}

func (s *server) ListInventoryDeployments(c fiber.Ctx, organization api.InventoryOrganizationSlugParam, params api.ListInventoryDeploymentsParams) error {
	if err := s.canReadInventory(c); err != nil {
		return err
	}
	page, err := s.listInventoryDeployments(c.Context(), organization, params)
	if err != nil {
		return err
	}
	return c.JSON(page)
}

func (s *server) listInventoryDeployments(ctx context.Context, organization string, params api.ListInventoryDeploymentsParams) (api.InventoryDeploymentPage, error) {
	org, after, err := parseInventoryResourceRequest(organization, params.Cursor, 3)
	if err != nil {
		return api.InventoryDeploymentPage{}, err
	}
	page, err := s.inventoryService.Deployments(ctx, org, inventoryLimit(params.Limit), after[0], after[1], after[2])
	if err != nil {
		return api.InventoryDeploymentPage{}, mapServiceErrorContext(ctx, err)
	}
	items := make([]api.InventoryDeployment, 0, len(page.Items))
	for _, row := range page.Items {
		items = append(items, api.InventoryDeployment{
			ProjectSlug: row.ProjectSlug.String(), EnvironmentSlug: row.EnvironmentSlug.String(), PipelineSlug: row.PipelineSlug,
			Revision: row.Revision, VersionSpecHash: row.VersionSpecHash, Paused: row.Paused, DeployedAt: row.DeployedAt.Time.UTC(),
		})
	}
	return api.InventoryDeploymentPage{Items: items, NextCursor: page.NextCursor}, nil
}

func parseInventoryResourceRequest(organization string, cursor *string, cursorParts int) (slug.Slug, [3]slug.Slug, error) {
	var after [3]slug.Slug
	org, err := slug.New(organization)
	if err != nil {
		return "", after, apierror.ValidationFailed("Invalid organization slug")
	}
	if cursor != nil {
		parts := strings.SplitN(*cursor, ":", cursorParts)
		if len(parts) != cursorParts {
			return "", after, apierror.ValidationFailed("Invalid inventory cursor")
		}
		for i, part := range parts {
			after[i], err = slug.New(part)
			if err != nil {
				return "", after, apierror.ValidationFailed("Invalid inventory cursor")
			}
		}
	}
	return org, after, nil
}

func (s *server) canReadInventory(c fiber.Ctx) error {
	input := authorization.Input{Action: model.Read, Resource: model.ResourceInstanceInventory}
	if key, ok := reqctx.GetAPIKeyPrincipal(c); ok {
		input.APIKeySlug = key.Slug
	} else {
		input.UserSlug = reqctx.GetUserSlug(c, s.sessionStore)
	}
	if err := s.canWithInput(c, input); err != nil {
		return err
	}
	if s.inventoryService == nil {
		return apierror.InternalServerError()
	}
	return nil
}

func inventorySlug(param *string) (slug.Slug, error) {
	if param == nil {
		return "", nil
	}
	return slug.New(*param)
}

func inventoryLimit(limit *api.LimitParam) int32 {
	if limit == nil {
		return 20
	}
	return *limit
}

// NewInventoryAuditMiddleware records attempts even when authentication or validation rejects the request.
func NewInventoryAuditMiddleware(logger *slog.Logger, store *session.Store) fiber.Handler {
	return func(c fiber.Ctx) error {
		path := strings.TrimSuffix(c.Path(), "/")
		const apiPrefix = "/api"
		if len(path) >= len(apiPrefix) && strings.EqualFold(path[:len(apiPrefix)], apiPrefix) {
			path = path[len(apiPrefix):]
		}
		route := strings.ToLower(path)
		method := c.Method()
		if method == fiber.MethodHead {
			method = fiber.MethodGet
		}
		if !strings.HasPrefix(route, "/admin/inventory/") {
			return c.Next()
		}
		scope := "instance"
		var organization slug.Slug
		const orgPrefix = "/admin/inventory/organizations/"
		if strings.HasPrefix(route, orgPrefix) {
			org, resource, found := strings.Cut(path[len(orgPrefix):], "/")
			if found {
				route, scope = orgPrefix+":organization_slug/"+strings.ToLower(resource), "organization"
				organization, _ = slug.New(org)
			}
		}
		operation := authorization.OperationForRoute(method, route)
		if operation == "" {
			return c.Next()
		}
		c.Set(fiber.HeaderCacheControl, "no-store")
		err := c.Next()
		status := c.Response().StatusCode()
		if err != nil {
			status = fiber.StatusInternalServerError
			var apiErr *apierror.Error
			var fiberErr *fiber.Error
			switch {
			case xerror.As(err, &apiErr):
				status = apiErr.HTTPStatus
			case xerror.As(err, &fiberErr):
				status = fiberErr.Code
			}
		}
		actorType, actorSlug, actorOrganization := "anonymous", "", ""
		if key, ok := reqctx.GetAPIKeyPrincipal(c); ok {
			actorType, actorSlug, actorOrganization = "api_key", key.Slug.String(), key.OrgSlug.String()
		} else if user, ok := reqctx.GetUserPrincipal(c, store); ok && user.Slug != "" {
			actorType, actorSlug = "user", user.Slug.String()
		}
		outcome := "success"
		if status >= 400 {
			outcome = "error"
		}
		attrs := []slog.Attr{
			slog.String("braidplane.event", "instance.inventory.read"),
			slog.String("action", operation), slog.String("target_scope", scope),
			slog.String("actor_type", actorType), slog.String("actor_slug", actorSlug),
			slog.String("outcome", outcome), slog.Int("http.status_code", status),
		}
		if organization != "" {
			attrs = append(attrs, slog.String("target_organization_slug", organization.String()))
		}
		if actorOrganization != "" {
			attrs = append(attrs, slog.String("actor_organization_slug", actorOrganization))
		}
		if operationID := reqctx.AuditOperation(c.Context()); operationID != "" {
			attrs = append(attrs, slog.String("audit_operation_id", operationID))
		}
		logger.LogAttrs(c.Context(), slog.LevelInfo, "Instance inventory access", attrs...)
		return err
	}
}
