package http

import (
	"context"
	"fmt"

	"github.com/gofiber/fiber/v3"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/ptr"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

func (s *server) ListRolePermissionCatalog(c fiber.Ctx, slugParam api.SlugParam) error {
	org, err := slug.New(slugParam)
	if err != nil {
		return apierror.ValidationFailed("Invalid organization slug")
	}
	if err := s.canOrg(c, org, model.Read, model.ResourceRoles); err != nil {
		return err
	}
	return c.JSON(rolePermissionCatalog())
}

func rolePermissionCatalog() api.RolePermissionCatalog {
	catalog := authorization.RolePermissionCatalog()
	result := api.RolePermissionCatalog{Permissions: make([]api.RolePermissionOption, 0, len(catalog))}
	for _, option := range catalog {
		result.Permissions = append(result.Permissions, api.RolePermissionOption{
			Resource: option.Resource, Action: api.RolePermissionOptionAction(option.Action),
			ResourceLabel: option.ResourceLabel, ActionLabel: option.ActionLabel,
		})
	}
	return result
}

func (s *server) ListRoles(
	c fiber.Ctx,
	slugParam api.SlugParam,
	params api.ListRolesParams,
) error {
	orgSlug, err := slug.New(slugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid organization slug: %v", err))
	}

	if err := s.canOrg(c, orgSlug, model.Read, model.ResourceRoles); err != nil {
		return err
	}

	if rolesIncludeDeleted(params) {
		if err := s.canOrg(c, orgSlug, model.Restore, model.ResourceRoles); err != nil {
			return err
		}
	}
	roles, err := s.listRoles(c.Context(), orgSlug, params)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(roles)
}

func rolesIncludeDeleted(params api.ListRolesParams) bool {
	return ptr.Value(params.IncludeDeleted) || ptr.Value(params.OnlyDeleted)
}

func (s *server) listRoles(ctx context.Context, org slug.Slug, params api.ListRolesParams) (api.RoleListResponse, error) {
	roles, err := s.rolesService.ListRoles(ctx, org, toRolesListRequest(params), rolesIncludeDeleted(params), ptr.Value(params.OnlyDeleted))
	if err != nil {
		return api.RoleListResponse{}, err
	}
	apiRoles := make([]api.OrgRole, 0, len(roles.Items))
	for _, role := range roles.Items {
		perms, err := s.rolesService.ListRolePermissions(ctx, org, role.Slug)
		if err != nil {
			return api.RoleListResponse{}, err
		}
		apiRoles = append(apiRoles, roleToHTTP(role, perms))
	}
	return api.RoleListResponse{
		Roles:      apiRoles,
		HasMore:    roles.HasMore,
		NextCursor: roles.NextCursor,
		PrevCursor: roles.PrevCursor,
	}, nil
}

func (s *server) CreateRole(c fiber.Ctx, slugParam api.SlugParam) error {
	orgSlug, err := slug.New(slugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid organization slug: %v", err))
	}

	if err := s.canOrg(c, orgSlug, model.Create, model.ResourceRoles); err != nil {
		return err
	}

	var req api.NewOrgRole
	if err := c.Bind().Body(&req); err != nil {
		return apierror.InvalidRequestBody()
	}

	var roleSlug slug.Slug
	if req.Slug != nil {
		parsed, err := slug.New(*req.Slug)
		if err != nil {
			return apierror.ValidationFailed(fmt.Sprintf("Invalid role slug: %v", err))
		}
		roleSlug = parsed
	}

	perms := permissionsFromAPI(req.Permissions)

	role, err := s.rolesService.CreateRoleWithPermissions(
		c.Context(),
		orgSlug,
		s.eventActor(c),
		model.NewRole{
			Name: req.Name,
			Slug: roleSlug,
		},
		perms,
	)
	if err != nil {
		return mapServiceError(err)
	}

	return c.Status(fiber.StatusCreated).JSON(roleToHTTP(*role, perms))
}

func (s *server) GetRole(
	c fiber.Ctx,
	slugParam api.SlugParam,
	roleSlugParam api.RoleSlugParam,
) error {
	orgSlug, err := slug.New(slugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid organization slug: %v", err))
	}

	roleSlug, err := slug.New(roleSlugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid role slug: %v", err))
	}

	if err := s.canOrg(c, orgSlug, model.Read, model.ResourceRoles); err != nil {
		return err
	}

	role, err := s.getRole(c.Context(), orgSlug, roleSlug)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(role)
}

func (s *server) getRole(ctx context.Context, org, roleSlug slug.Slug) (api.OrgRole, error) {
	role, err := s.rolesService.GetRole(ctx, org, roleSlug)
	if err != nil {
		return api.OrgRole{}, err
	}
	perms, err := s.rolesService.ListRolePermissions(ctx, org, roleSlug)
	if err != nil {
		return api.OrgRole{}, err
	}
	return roleToHTTP(*role, perms), nil
}

func (s *server) UpdateRole(
	c fiber.Ctx,
	slugParam api.SlugParam,
	roleSlugParam api.RoleSlugParam,
) error {
	orgSlug, err := slug.New(slugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid organization slug: %v", err))
	}

	roleSlug, err := slug.New(roleSlugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid role slug: %v", err))
	}

	if err := s.canOrg(c, orgSlug, model.Update, model.ResourceRoles); err != nil {
		return err
	}

	var req api.UpdateOrgRole
	if err := c.Bind().Body(&req); err != nil {
		return apierror.InvalidRequestBody()
	}

	perms := permissionsFromAPI(req.Permissions)

	err = s.rolesService.UpdateRoleWithPermissions(
		c.Context(),
		orgSlug,
		roleSlug,
		s.eventActor(c),
		model.UpdateRole{Name: req.Name},
		perms,
	)
	if err != nil {
		return mapServiceError(err)
	}

	return c.SendStatus(fiber.StatusNoContent)
}

func (s *server) DeleteRole(
	c fiber.Ctx,
	slugParam api.SlugParam,
	roleSlugParam api.RoleSlugParam,
) error {
	orgSlug, err := slug.New(slugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid organization slug: %v", err))
	}

	roleSlug, err := slug.New(roleSlugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid role slug: %v", err))
	}

	if err := s.canOrg(c, orgSlug, model.Delete, model.ResourceRoles); err != nil {
		return err
	}

	err = s.rolesService.DeleteRole(c.Context(), orgSlug, roleSlug, s.eventActor(c))
	if err != nil {
		return mapServiceError(err)
	}

	return c.SendStatus(fiber.StatusNoContent)
}

func (s *server) RestoreRole(
	c fiber.Ctx,
	slugParam api.SlugParam,
	roleSlugParam api.RoleSlugParam,
) error {
	orgSlug, err := slug.New(slugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid organization slug: %v", err))
	}

	roleSlug, err := slug.New(roleSlugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid role slug: %v", err))
	}

	if err := s.canOrg(c, orgSlug, model.Restore, model.ResourceRoles); err != nil {
		return err
	}

	err = s.rolesService.RestoreRole(c.Context(), orgSlug, roleSlug, s.eventActor(c))
	if err != nil {
		return mapServiceError(err)
	}

	return c.SendStatus(fiber.StatusNoContent)
}

func permissionsFromAPI(perms []api.Permission) []model.RolePermission {
	converted := make([]model.RolePermission, 0, len(perms))
	for _, perm := range perms {
		convertedPerm := model.RolePermission{
			Resource: perm.Resource,
			Action:   string(perm.Action),
		}

		converted = append(converted, convertedPerm)
	}

	return converted
}

func permissionToHTTP(permission model.RolePermission) api.Permission {
	return api.Permission{
		Resource: permission.Resource,
		Action:   api.PermissionAction(permission.Action),
	}
}

func roleToHTTP(role model.OrgRole, perms []model.RolePermission) api.OrgRole {
	apiPermissions := make([]api.Permission, 0, len(perms))
	for _, perm := range perms {
		apiPermissions = append(apiPermissions, permissionToHTTP(perm))
	}

	return api.OrgRole{
		Slug:        role.Slug.String(),
		Name:        role.Name,
		IsDefault:   role.IsDefault,
		Permissions: apiPermissions,
		DeletedAt:   role.DeletedAt,
		CreatedAt:   role.CreatedAt,
		UpdatedAt:   role.UpdatedAt,
	}
}
