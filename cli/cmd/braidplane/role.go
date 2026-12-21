package main

import (
	"context"
	"strings"

	api "github.com/Braidplane/braidplane-core/cli/apiclient"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

type roleCommand struct {
	List    listRolesCommand   `cmd:"" help:"List roles in the configured organization."`
	Get     getRoleCommand     `cmd:"" help:"Get an organization role."`
	Create  createRoleCommand  `cmd:"" help:"Create a custom organization role."`
	Update  updateRoleCommand  `cmd:"" help:"Replace a custom organization role's name and permissions."`
	Archive archiveRoleCommand `cmd:"" help:"Archive a custom role. Restore it to use the same slug again."`
	Restore restoreRoleCommand `cmd:"" help:"Restore an archived custom organization role."`
	Grant   roleGrantCommand   `cmd:"" help:"List, add, or revoke explicit scoped role grants."`
}

type roleGrantCommand struct {
	List   listRoleGrantsCommand  `cmd:"" help:"List explicit scoped role grants."`
	Assign assignRoleGrantCommand `cmd:"" help:"Add a role to a member or API key at an organization, project, environment, or resource scope (PAT only)."`
	Revoke revokeRoleGrantCommand `cmd:"" help:"Revoke a scoped grant and keep the primary role and other grants (PAT only)."`
}

type listRoleGrantsCommand struct {
	apiAuthFlags
	pageFlags
}

func (c *listRoleGrantsCommand) Run(output *cliOutput, runtime *cliRuntime) error {
	client, err := newAPIClient(c.apiAuthFlags, runtime)
	if err != nil {
		return err
	}
	params := &api.ListRoleGrantsParams{}
	if err := applyPageFlags(c.pageFlags, &params.Limit, &params.Cursor, &params.Direction); err != nil {
		return err
	}
	grants, err := client.listRoleGrants(context.Background(), params)
	if err != nil {
		return err
	}
	return writeCLIJSON(output.stdout, grants)
}

type roleGrantFlags struct {
	SubjectKind string `help:"Grant subject kind (member or api_key)." name:"subject-kind" required:""`
	Subject     string `help:"Member or API key public slug." name:"subject" required:""`
	Role        string `help:"Role public slug." name:"role" required:""`
	Scope       string `help:"Grant scope (organization, project, environment, or resource)." name:"scope" required:""`
	Target      string `help:"Public slug for a project, environment, or individual resource." name:"target"`
	TargetKind  string `help:"Authorization target kind for resource scope (required)." name:"target-kind"`
	Project     string `help:"Owning project public slug for a resource target." name:"project"`
	Environment string `help:"Owning environment public slug for a resource target." name:"environment"`
	DataSource  string `help:"Owning data source public slug for a resource target." name:"data-source"`
	Parent      string `help:"Owning parent public slug for a resource target." name:"parent"`
}

func (f roleGrantFlags) request() (api.NewRoleGrant, error) {
	subjectKind := api.NewRoleGrantSubjectKind(f.SubjectKind)
	scope := api.NewRoleGrantScope(f.Scope)
	if !subjectKind.Valid() || !scope.Valid() {
		return api.NewRoleGrant{}, xerror.ValidationFailed().Detail("subject-kind must be member or api_key and scope must be organization, project, environment, or resource")
	}
	hasQualifiers := f.Project != "" || f.Environment != "" || f.DataSource != "" || f.Parent != ""
	switch {
	case scope == api.NewRoleGrantScopeOrganization && (f.Target != "" || f.TargetKind != "" || hasQualifiers):
		return api.NewRoleGrant{}, xerror.ValidationFailed().Detail("organization scope does not accept a target or resource qualifiers")
	case scope != api.NewRoleGrantScopeOrganization && f.Target == "":
		return api.NewRoleGrant{}, xerror.ValidationFailed().Detail("project, environment, and resource scopes require --target")
	case scope == api.NewRoleGrantScopeResource && f.TargetKind == "":
		return api.NewRoleGrant{}, xerror.ValidationFailed().Detail("resource scope requires --target-kind")
	case scope != api.NewRoleGrantScopeResource && f.TargetKind != "":
		return api.NewRoleGrant{}, xerror.ValidationFailed().Detail("--target-kind applies only to resource scope")
	case scope != api.NewRoleGrantScopeResource && hasQualifiers:
		return api.NewRoleGrant{}, xerror.ValidationFailed().Detail("resource qualifiers apply only to resource scope")
	}
	return api.NewRoleGrant{
		SubjectKind: subjectKind, SubjectSlug: f.Subject, RoleSlug: f.Role, Scope: scope,
		TargetKind: optionalString(f.TargetKind), TargetSlug: optionalString(f.Target),
		ProjectSlug: optionalAPISlug(f.Project), EnvironmentSlug: optionalAPISlug(f.Environment),
		DatasourceSlug: optionalAPISlug(f.DataSource), ParentSlug: optionalAPISlug(f.Parent),
	}, nil
}

type assignRoleGrantCommand struct {
	apiAuthFlags
	roleGrantFlags
}

func (c *assignRoleGrantCommand) Run(output *cliOutput, runtime *cliRuntime) error {
	body, err := c.request()
	if err != nil {
		return err
	}
	client, err := newPATRoleGrantClient(c.apiAuthFlags, runtime)
	if err != nil {
		return err
	}
	grant, err := client.createRoleGrant(context.Background(), body)
	if err != nil {
		return err
	}
	return writeCLIJSON(output.stdout, grant)
}

type revokeRoleGrantCommand struct {
	apiAuthFlags
	GrantSlug string `arg:"" name:"grant-slug" help:"Additional role grant public slug." required:""`
}

func (c *revokeRoleGrantCommand) Run(_ *cliOutput, runtime *cliRuntime) error {
	client, err := newPATRoleGrantClient(c.apiAuthFlags, runtime)
	if err != nil {
		return err
	}
	return client.revokeRoleGrant(context.Background(), c.GrantSlug)
}

func newPATRoleGrantClient(flags apiAuthFlags, runtime *cliRuntime) (*cliAPIClient, error) {
	cfg, err := flags.resolvePATAuthConfig(runtime)
	if err != nil {
		return nil, err
	}
	return newCLIAPIClient(cfg)
}

type listRolesCommand struct {
	apiAuthFlags
	iamPaginationFlags
	IncludeArchived bool `help:"Include archived roles." name:"include-archived"`
	OnlyArchived    bool `help:"Return only archived roles." name:"only-archived"`
}

func (c *listRolesCommand) Run(output *cliOutput, runtime *cliRuntime) error {
	if err := c.validate(func(value string) bool {
		return api.ListRolesParamsSortBy(value).Valid()
	}); err != nil {
		return err
	}
	client, err := newAPIClient(c.apiAuthFlags, runtime)
	if err != nil {
		return err
	}
	params := api.ListRolesParams{}
	setRolePagination(&params, c.iamPaginationFlags)
	if c.IncludeArchived {
		params.IncludeDeleted = &c.IncludeArchived
	}
	if c.OnlyArchived {
		params.OnlyDeleted = &c.OnlyArchived
	}
	roles, err := client.listRoles(context.Background(), &params)
	if err != nil {
		return err
	}
	return writeCLIJSON(output.stdout, roles)
}

func setRolePagination(params *api.ListRolesParams, flags iamPaginationFlags) {
	if flags.Limit != 0 {
		value := flags.Limit
		params.Limit = &value
	}
	if flags.Cursor != "" {
		value := flags.Cursor
		params.Cursor = &value
	}
	if flags.SortBy != "" {
		value := api.ListRolesParamsSortBy(flags.SortBy)
		params.SortBy = &value
	}
	if flags.Order != "" {
		value := api.ListRolesParamsOrder(flags.Order)
		params.Order = &value
	}
	if flags.Direction != "" {
		value := api.ListRolesParamsDirection(flags.Direction)
		params.Direction = &value
	}
}

type getRoleCommand struct {
	apiAuthFlags
	RoleSlug string `arg:"" name:"role-slug" help:"Role slug." required:""`
}

func (c *getRoleCommand) Run(output *cliOutput, runtime *cliRuntime) error {
	client, err := newAPIClient(c.apiAuthFlags, runtime)
	if err != nil {
		return err
	}
	role, err := client.getRole(context.Background(), c.RoleSlug)
	if err != nil {
		return err
	}
	return writeCLIJSON(output.stdout, role)
}

type roleDefinitionFlags struct {
	Name        string   `help:"Role display name." name:"name" required:""`
	Permissions []string `help:"Permission as resource:action; pass a comma-separated list or repeat the flag." name:"permission" required:""`
}

func (f roleDefinitionFlags) apiPermissions() ([]api.Permission, error) {
	permissions := make([]api.Permission, 0, len(f.Permissions))
	for _, raw := range f.Permissions {
		resource, actionText, found := strings.Cut(raw, ":")
		resource = strings.TrimSpace(resource)
		action := api.PermissionAction(strings.TrimSpace(actionText))
		if !found || resource == "" || !action.Valid() {
			return nil, xerror.ValidationFailed().Detailf(
				"permission %q must use resource:action with a supported action", raw,
			)
		}
		permissions = append(permissions, api.Permission{Resource: resource, Action: action})
	}
	return permissions, nil
}

type createRoleCommand struct {
	apiAuthFlags
	roleDefinitionFlags
	Slug string `help:"Role slug. Generated by the API when omitted." name:"slug"`
}

func (c *createRoleCommand) Run(output *cliOutput, runtime *cliRuntime) error {
	permissions, err := c.apiPermissions()
	if err != nil {
		return err
	}
	client, err := newAPIClient(c.apiAuthFlags, runtime)
	if err != nil {
		return err
	}
	role, err := client.createRole(context.Background(), api.NewOrgRole{
		Name: c.Name, Slug: optionalAPISlug(c.Slug), Permissions: permissions,
	})
	if err != nil {
		return err
	}
	return writeCLIJSON(output.stdout, role)
}

type updateRoleCommand struct {
	apiAuthFlags
	roleDefinitionFlags
	RoleSlug string `arg:"" name:"role-slug" help:"Role slug." required:""`
}

func (c *updateRoleCommand) Run(_ *cliOutput, runtime *cliRuntime) error {
	permissions, err := c.apiPermissions()
	if err != nil {
		return err
	}
	client, err := newAPIClient(c.apiAuthFlags, runtime)
	if err != nil {
		return err
	}
	return client.updateRole(context.Background(), c.RoleSlug, api.UpdateOrgRole{Name: c.Name, Permissions: permissions})
}

type archiveRoleCommand struct {
	apiAuthFlags
	RoleSlug string `arg:"" name:"role-slug" help:"Role slug." required:""`
}

func (c *archiveRoleCommand) Run(_ *cliOutput, runtime *cliRuntime) error {
	client, err := newAPIClient(c.apiAuthFlags, runtime)
	if err != nil {
		return err
	}
	return client.archiveRole(context.Background(), c.RoleSlug)
}

type restoreRoleCommand struct {
	apiAuthFlags
	RoleSlug string `arg:"" name:"role-slug" help:"Role slug." required:""`
}

func (c *restoreRoleCommand) Run(_ *cliOutput, runtime *cliRuntime) error {
	client, err := newAPIClient(c.apiAuthFlags, runtime)
	if err != nil {
		return err
	}
	return client.restoreRole(context.Background(), c.RoleSlug)
}
