package http

import (
	"context"
	"encoding/json"
	"regexp"
	"strings"

	"github.com/gofiber/fiber/v3"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

var (
	authorizationKeyPattern      = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,99}$`)
	authorizationDeliveryPattern = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)
)

const effectivePermissionsOperation = "getEffectivePermissions"

func (s *server) GetEffectivePermissions(c fiber.Ctx, orgParam api.SlugParam, params api.GetEffectivePermissionsParams) error {
	c.Set(fiber.HeaderCacheControl, "private, no-store")
	org, err := slug.New(orgParam)
	if err != nil {
		return apierror.ValidationFailed("Invalid organization slug")
	}
	input := authorization.Input{OrgSlug: &org, Source: s.authenticatedSource(c), Operation: routeOperation(c)}
	if key, ok := reqctx.GetAPIKeyPrincipal(c); ok {
		if key.OrgSlug != org {
			return c.JSON(fiber.Map{"permissions": []api.Permission{}})
		}
		input.APIKeySlug = key.Slug
		input.APIKeyRoleSlug = key.Role
	} else if user, ok := reqctx.GetUserPrincipal(c, s.sessionStore); ok {
		input.UserSlug = user.Slug
	} else {
		return apierror.Unauthorized()
	}

	input.ProjectDataSourceBindings = params.ProjectDatasourceBindings != nil && *params.ProjectDatasourceBindings
	input.Target, err = effectivePermissionsTarget(params)
	if err != nil {
		return err
	}
	result, err := s.readEffectivePermissions(c.Context(), input)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(result)
}

func (s *server) readEffectivePermissions(ctx context.Context, input authorization.Input) (api.GetEffectivePermissions200JSONResponse, error) {
	permissions, err := s.authorizationService.EffectivePermissions(ctx, input)
	if err != nil {
		return api.GetEffectivePermissions200JSONResponse{}, err
	}
	allowed := make([]api.Permission, 0, len(permissions))
	for _, permission := range permissions {
		allowed = append(allowed, permissionToHTTP(permission))
	}
	return api.GetEffectivePermissions200JSONResponse{Permissions: allowed}, nil
}

func effectivePermissionsTarget(params api.GetEffectivePermissionsParams) (model.AuthorizationTarget, error) {
	target, err := parseAuthorizationTarget(params)
	if err != nil {
		return target, err
	}
	projectEnvironment := target.Kind == "project_environments" && target.ProjectSlug != "" && target.EnvironmentSlug != ""
	if !projectEnvironment && ((target.Kind == "") != (target.Slug == "") || (target.Kind == "" && target != (model.AuthorizationTarget{}))) {
		return target, apierror.ValidationFailed("A target requires a kind and slug")
	}
	return target, nil
}

func prepareMCPEffectivePermissions(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Query api.GetEffectivePermissionsParams `json:"query"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	target, err := effectivePermissionsTarget(args.Query)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Target:                    target,
		projectDataSourceBindings: args.Query.ProjectDatasourceBindings != nil && *args.Query.ProjectDatasourceBindings,
		inspectOwnPermissions:     true,
	}, nil
}

func (s *server) inspectMCPEffectivePermissions(ctx context.Context, input authorization.Input) (api.GetEffectivePermissions200JSONResponse, error) {
	if input.Operation != effectivePermissionsOperation {
		return api.GetEffectivePermissions200JSONResponse{}, xerror.Unexpected().Detail("invalid MCP permission inspection operation")
	}
	return s.readEffectivePermissions(ctx, input)
}

func parseAuthorizationTarget(params api.GetEffectivePermissionsParams) (model.AuthorizationTarget, error) {
	var target model.AuthorizationTarget
	var err error
	if params.TargetKind != nil {
		target.Kind = *params.TargetKind
	}
	for _, field := range []struct {
		raw   *string
		value *slug.Slug
	}{
		{params.ParentSlug, &target.ParentSlug},
		{params.ProjectSlug, &target.ProjectSlug},
		{params.EnvironmentSlug, &target.EnvironmentSlug},
		{params.DatasourceSlug, &target.DataSourceSlug},
	} {
		if field.raw == nil {
			continue
		}
		*field.value, err = slug.New(*field.raw)
		if err != nil {
			return target, apierror.ValidationFailed("Invalid authorization target slug")
		}
	}
	if params.TargetSlug != nil {
		value := *params.TargetSlug
		switch strings.TrimSuffix(target.Kind, "_upsert") {
		case "environment_secrets", "environment_runtime_variables", "runtime_variable_definitions":
			if !authorizationKeyPattern.MatchString(value) {
				return target, apierror.ValidationFailed("Invalid runtime key")
			}
		case "webhook_deliveries":
			if !authorizationDeliveryPattern.MatchString(value) {
				return target, apierror.ValidationFailed("Invalid delivery identifier")
			}
		default:
			if _, err = slug.New(value); err != nil {
				return target, apierror.ValidationFailed("Invalid authorization target slug")
			}
		}
		target.Slug = slug.Slug(value)
	}
	return target, nil
}
