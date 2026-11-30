package http

import (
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
	after, err := inventorySlug(params.Cursor)
	if err != nil {
		return apierror.ValidationFailed("Invalid inventory cursor")
	}
	user, err := inventorySlug(params.Slug)
	if err != nil {
		return apierror.ValidationFailed("Invalid user slug")
	}
	page, err := s.inventoryService.Users(c.Context(), inventoryLimit(params.Limit), after, user, params.Email)
	if err != nil {
		return mapServiceError(err)
	}
	items := make([]api.InventoryUser, 0, len(page.Items))
	for _, row := range page.Items {
		items = append(items, api.InventoryUser{
			Slug: row.Slug.String(), Name: row.FullName, Role: row.Role,
			Verified: row.Verified.Bool, CreatedAt: row.CreatedAt.Time.UTC(),
		})
	}
	return c.JSON(api.InventoryUserPage{Items: items, NextCursor: page.NextCursor})
}

func (s *server) ListInventoryOrganizations(c fiber.Ctx, params api.ListInventoryOrganizationsParams) error {
	if err := s.canReadInventory(c); err != nil {
		return err
	}
	after, err := inventorySlug(params.Cursor)
	if err != nil {
		return apierror.ValidationFailed("Invalid inventory cursor")
	}
	page, err := s.inventoryService.Organizations(c.Context(), inventoryLimit(params.Limit), after)
	if err != nil {
		return mapServiceError(err)
	}
	items := make([]api.InventoryOrganization, 0, len(page.Items))
	for _, row := range page.Items {
		items = append(items, api.InventoryOrganization{
			Slug: row.Slug.String(), Name: row.Name, CreatedAt: row.CreatedAt.Time.UTC(),
		})
	}
	return c.JSON(api.InventoryOrganizationPage{Items: items, NextCursor: page.NextCursor})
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
		path := strings.TrimSuffix(strings.TrimPrefix(strings.ToLower(c.Path()), "/api"), "/")
		method := c.Method()
		if method == fiber.MethodHead {
			method = fiber.MethodGet
		}
		operation := authorization.OperationForRoute(method, path)
		if !strings.HasPrefix(path, "/admin/inventory/") || operation == "" {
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
			slog.String("action", operation), slog.String("target_scope", "instance"),
			slog.String("actor_type", actorType), slog.String("actor_slug", actorSlug),
			slog.String("outcome", outcome), slog.Int("http.status_code", status),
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
