package http

import (
	"github.com/gofiber/fiber/v3"

	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
)

// NewMCPDelegatedOperationAuth adapts an OAuth grant to the shared Core operation
// handlers. Use it only at the operation boundary, after route parameters are available.
func NewMCPDelegatedOperationAuth(tokens *mcpauthsvc.TokenService) (func(fiber.Ctx, fiber.Handler) error, error) {
	if tokens == nil || tokens.Deployment() == nil {
		return nil, xerror.Unexpected().Detail("MCP operation authentication requires the deployment token service")
	}
	resourceMetadata, metadata := tokens.Deployment().ProtectedResourceDiscovery()
	unauthorized := func(c fiber.Ctx) error {
		c.Set(fiber.HeaderWWWAuthenticate, `Bearer resource_metadata="`+resourceMetadata+`"`)
		return apierror.Unauthorized()
	}
	return func(c fiber.Ctx, next fiber.Handler) error {
		c.Set(fiber.HeaderCacheControl, "private, no-store")
		token, ok := mcpBearer(c)
		if !ok {
			return unauthorized(c)
		}
		operation := routeOperation(c)
		org, err := slug.New(c.Params("slug"))
		if err != nil || operation == "" {
			return apierror.Forbidden("operation", "delegated")
		}
		ctx, principal, err := tokens.AuthenticateDelegatedRequest(c.Context(), token, metadata.Resource, org)
		if xerror.Is(err, mcpauthsvc.ErrInvalidAccessToken) {
			return unauthorized(c)
		}
		if err != nil {
			return apierror.InternalServerError()
		}
		if !authorization.DelegatedOperationInScope(ctx, operation) {
			return apierror.Forbidden("operation", "delegated")
		}
		if _, authenticated := reqctx.GetAPIKeyPrincipal(c); authenticated {
			return unauthorized(c)
		}
		c.SetContext(ctx)
		if principal.User != "" {
			reqctx.SetUserPrincipal(c, reqctx.UserPrincipal{Slug: principal.User, Source: reqctx.UserPrincipalSourceDelegated})
		} else {
			reqctx.SetUserPrincipal(c, reqctx.UserPrincipal{})
			reqctx.SetAPIKeyPrincipal(c, reqctx.APIKeyPrincipal{
				Slug: principal.APIKey, OrgSlug: principal.Organization,
			})
		}
		return next(c)
	}, nil
}
