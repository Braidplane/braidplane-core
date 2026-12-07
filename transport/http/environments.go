package http

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/gofiber/fiber/v3"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func (s *server) ListEnvironments(
	c fiber.Ctx,
	slugParam api.SlugParam,
	params api.ListEnvironmentsParams,
) error {
	orgSlug, err := slug.New(slugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid organization slug: %v", err))
	}

	// This endpoint exposes the project environment catalog. Pipeline-read
	// callers must use explicit environment-scoped runtime paths instead.
	if err := s.canOrg(c, orgSlug, model.Read, model.ResourceEnvironments); err != nil {
		return err
	}

	response, err := s.listEnvironments(c.Context(), orgSlug, params)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(response)
}

func (s *server) listEnvironments(ctx context.Context, org slug.Slug, params api.ListEnvironmentsParams) (api.EnvironmentListResponse, error) {
	response, err := s.environmentsService.ListEnvironments(ctx, org, toEnvironmentsListRequest(params))
	if err != nil {
		return api.EnvironmentListResponse{}, err
	}
	environments := make([]api.Environment, 0, len(response.Items))
	for _, environment := range response.Items {
		environments = append(environments, environmentToHTTP(environment))
	}

	return api.EnvironmentListResponse{
		Environments: environments,
		HasMore:      response.HasMore,
		NextCursor:   response.NextCursor,
		PrevCursor:   response.PrevCursor,
	}, nil
}

func (s *server) CreateEnvironment(c fiber.Ctx, slugParam api.SlugParam) error {
	orgSlug, err := slug.New(slugParam)
	if err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid organization slug: %v", err))
	}

	if err := s.canOrg(c, orgSlug, model.Create, model.ResourceEnvironments); err != nil {
		return err
	}

	var req api.NewEnvironment
	if err := c.Bind().Body(&req); err != nil {
		return apierror.InvalidRequestBody()
	}
	input, err := newEnvironmentFromHTTP(req)
	if err != nil {
		return err
	}
	created, err := s.createEnvironment(c.Context(), orgSlug, input)
	if err != nil {
		return mapServiceError(err)
	}
	return c.Status(fiber.StatusCreated).JSON(created)
}

func newEnvironmentFromHTTP(req api.NewEnvironment) (model.NewEnvironment, error) {
	var environmentSlug slug.Slug
	if req.Slug != nil {
		parsedSlug, err := slug.New(*req.Slug)
		if err != nil {
			return model.NewEnvironment{}, apierror.ValidationFailed(fmt.Sprintf("Invalid environment slug: %v", err))
		}
		environmentSlug = parsedSlug
	}
	environmentColor, err := environmentColorFromHTTP(req.Color)
	if err != nil {
		return model.NewEnvironment{}, apierror.ValidationFailed(fmt.Sprintf("Invalid environment color: %v", err))
	}
	return model.NewEnvironment{
		Name: req.Name, Slug: environmentSlug, Description: environmentDescriptionFromHTTP(req.Description),
		Color: environmentColor, Protected: req.Protected != nil && *req.Protected,
	}, nil
}

func (s *server) createEnvironment(ctx context.Context, org slug.Slug, input model.NewEnvironment) (api.Environment, error) {
	created, err := s.environmentsService.CreateEnvironment(ctx, org, input, reqctx.AuditActor(ctx))
	if err != nil {
		return api.Environment{}, err
	}
	return environmentToHTTP(*created), nil
}

func (s *server) GetEnvironment(
	c fiber.Ctx,
	slugParam api.SlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
) error {
	orgSlug, environmentSlug, err := parseEnvironmentPath(slugParam, environmentSlugParam)
	if err != nil {
		return err
	}

	if err := s.canOrg(c, orgSlug, model.Read, model.ResourceEnvironments); err != nil {
		return err
	}

	environment, err := s.getEnvironment(c.Context(), orgSlug, environmentSlug)
	if err != nil {
		return mapServiceError(err)
	}

	return c.JSON(environment)
}

func (s *server) getEnvironment(ctx context.Context, org, env slug.Slug) (api.Environment, error) {
	environment, err := s.environmentsService.GetEnvironment(ctx, org, env)
	if err != nil {
		return api.Environment{}, err
	}
	return environmentToHTTP(*environment), nil
}

func (s *server) UpdateEnvironment(
	c fiber.Ctx,
	slugParam api.SlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
) error {
	orgSlug, environmentSlug, err := parseEnvironmentPath(slugParam, environmentSlugParam)
	if err != nil {
		return err
	}

	if err := s.canOrg(c, orgSlug, model.Update, model.ResourceEnvironments); err != nil {
		return err
	}

	var req api.UpdateEnvironment
	if err := c.Bind().Body(&req); err != nil {
		return apierror.InvalidRequestBody()
	}
	if !jsonBodyHasBoolField(c.Body(), "protected") {
		return apierror.ValidationFailed("protected is required")
	}
	input, err := updateEnvironmentFromHTTP(req)
	if err != nil {
		return err
	}
	environment, err := s.updateEnvironment(c.Context(), orgSlug, environmentSlug, input)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(environment)
}

func updateEnvironmentFromHTTP(req api.UpdateEnvironment) (model.UpdateEnvironment, error) {
	environmentColor, err := environmentColorFromHTTP(req.Color)
	if err != nil {
		return model.UpdateEnvironment{}, apierror.ValidationFailed(fmt.Sprintf("Invalid environment color: %v", err))
	}
	var confirmation *slug.Slug
	if err := protectedConfirmationFromNullableSlug(req.ProtectedEnvironmentConfirmation, &confirmation); err != nil {
		return model.UpdateEnvironment{}, apierror.ValidationFailed(fmt.Sprintf("Invalid protected environment confirmation: %v", err))
	}
	return model.UpdateEnvironment{
		Name: req.Name, Description: environmentDescriptionFromHTTP(req.Description), Color: environmentColor,
		Protected: req.Protected, ProtectedEnvironmentConfirmation: confirmation,
	}, nil
}

func (s *server) updateEnvironment(ctx context.Context, org, env slug.Slug, input model.UpdateEnvironment) (api.Environment, error) {
	environment, err := s.environmentsService.UpdateEnvironment(ctx, org, env, input, reqctx.AuditActor(ctx))
	if err != nil {
		return api.Environment{}, err
	}
	return environmentToHTTP(*environment), nil
}

func jsonBodyHasBoolField(body []byte, field string) bool {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		return false
	}
	value, ok := raw[field]
	if !ok {
		return false
	}
	var parsed bool
	return json.Unmarshal(value, &parsed) == nil
}

func (s *server) DeleteEnvironment(
	c fiber.Ctx,
	slugParam api.SlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
	params api.DeleteEnvironmentParams,
) error {
	orgSlug, environmentSlug, err := parseEnvironmentPath(slugParam, environmentSlugParam)
	if err != nil {
		return err
	}

	if err := s.canOrg(c, orgSlug, model.Delete, model.ResourceEnvironments); err != nil {
		return err
	}
	input, err := deleteEnvironmentFromHTTP(params)
	if err != nil {
		return err
	}
	ctx := c.Context()
	if err := s.environmentsService.DeleteEnvironment(ctx, orgSlug, environmentSlug, input, reqctx.AuditActor(ctx)); err != nil {
		return mapServiceError(err)
	}

	return c.SendStatus(fiber.StatusNoContent)
}

func deleteEnvironmentFromHTTP(params api.DeleteEnvironmentParams) (model.DeleteEnvironment, error) {
	var confirmation *slug.Slug
	if err := protectedConfirmationFromParam(params.ProtectedEnvironmentConfirmation, &confirmation); err != nil {
		return model.DeleteEnvironment{}, apierror.ValidationFailed(fmt.Sprintf("Invalid protected environment confirmation: %v", err))
	}
	return model.DeleteEnvironment{
		Reason:                           params.DeleteReason,
		ProtectedEnvironmentConfirmation: confirmation,
	}, nil
}

func (s *server) ListProjectEnvironments(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	params api.ListProjectEnvironmentsParams,
) error {
	orgSlug, projectSlug, err := parseProjectPath(slugParam, projectSlugParam)
	if err != nil {
		return err
	}

	if err := s.canOrg(c, orgSlug, model.Read, model.ResourceEnvironments); err != nil {
		return err
	}

	response, err := s.listProjectEnvironments(c.Context(), orgSlug, projectSlug, params)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(response)
}

func (s *server) listProjectEnvironments(ctx context.Context, org, project slug.Slug, params api.ListProjectEnvironmentsParams) (api.ProjectEnvironmentListResponse, error) {
	response, err := s.environmentsService.ListProjectEnvironments(ctx, org, project, toProjectEnvironmentsListRequest(params))
	if err != nil {
		return api.ProjectEnvironmentListResponse{}, err
	}
	projectEnvironments := make([]api.ProjectEnvironment, 0, len(response.Items))
	for _, projectEnvironment := range response.Items {
		projectEnvironments = append(projectEnvironments, projectEnvironmentToHTTP(projectEnvironment))
	}

	return api.ProjectEnvironmentListResponse{
		ProjectEnvironments: projectEnvironments,
		HasMore:             response.HasMore,
		NextCursor:          response.NextCursor,
		PrevCursor:          response.PrevCursor,
	}, nil
}

func (s *server) EnableProjectEnvironment(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
) error {
	orgSlug, projectSlug, environmentSlug, err := parseProjectEnvironmentPath(
		slugParam,
		projectSlugParam,
		environmentSlugParam,
	)
	if err != nil {
		return err
	}

	if err := s.canTarget(c, orgSlug, model.Update, model.ResourceEnvironments, model.AuthorizationTarget{Kind: "projects", Slug: projectSlug}); err != nil {
		return err
	}

	var req api.EnableProjectEnvironmentRequest
	if len(c.Body()) > 0 {
		if err := c.Bind().Body(&req); err != nil {
			return apierror.InvalidRequestBody()
		}
	}
	input, err := enableProjectEnvironmentFromHTTP(req)
	if err != nil {
		return err
	}
	projectEnvironment, err := s.enableProjectEnvironment(c.Context(), orgSlug, projectSlug, environmentSlug, input)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(projectEnvironment)
}

func enableProjectEnvironmentFromHTTP(req api.EnableProjectEnvironmentRequest) (model.EnableProjectEnvironment, error) {
	var confirmation *slug.Slug
	if err := protectedConfirmationFromNullableSlug(req.ProtectedEnvironmentConfirmation, &confirmation); err != nil {
		return model.EnableProjectEnvironment{}, apierror.ValidationFailed(fmt.Sprintf("Invalid protected environment confirmation: %v", err))
	}
	return model.EnableProjectEnvironment{
		IsDefault: req.IsDefault != nil && *req.IsDefault, ProtectedEnvironmentConfirmation: confirmation,
	}, nil
}

func (s *server) enableProjectEnvironment(ctx context.Context, org, project, env slug.Slug, input model.EnableProjectEnvironment) (api.ProjectEnvironment, error) {
	projectEnvironment, err := s.environmentsService.EnableProjectEnvironment(ctx, org, project, env, input, reqctx.AuditActor(ctx))
	if err != nil {
		return api.ProjectEnvironment{}, err
	}
	return projectEnvironmentToHTTP(*projectEnvironment), nil
}

func (s *server) DisableProjectEnvironment(
	c fiber.Ctx,
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
	params api.DisableProjectEnvironmentParams,
) error {
	orgSlug, projectSlug, environmentSlug, err := parseProjectEnvironmentPath(
		slugParam,
		projectSlugParam,
		environmentSlugParam,
	)
	if err != nil {
		return err
	}

	if err := s.canOrg(c, orgSlug, model.Delete, model.ResourceEnvironments); err != nil {
		return err
	}
	var confirmation *slug.Slug
	if err := protectedConfirmationFromParam(params.ProtectedEnvironmentConfirmation, &confirmation); err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid protected environment confirmation: %v", err))
	}

	if err := s.disableProjectEnvironment(c.Context(), orgSlug, projectSlug, environmentSlug, confirmation); err != nil {
		return mapServiceError(err)
	}

	return c.SendStatus(fiber.StatusNoContent)
}

func (s *server) disableProjectEnvironment(ctx context.Context, org, project, env slug.Slug, confirmation *slug.Slug) error {
	return s.environmentsService.DisableProjectEnvironment(ctx, org, project, env, confirmation, reqctx.AuditActor(ctx))
}

func (s *server) ListEnvironmentRuntimeVariables(
	c fiber.Ctx,
	slugParam api.SlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
	params api.ListEnvironmentRuntimeVariablesParams,
) error {
	orgSlug, environmentSlug, err := parseEnvironmentPath(slugParam, environmentSlugParam)
	if err != nil {
		return err
	}

	if err := s.canOrg(c, orgSlug, model.Read, model.ResourceEnvironments); err != nil {
		return err
	}

	response, err := s.listEnvironmentRuntimeVariables(c.Context(), orgSlug, environmentSlug, params)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(response)
}

func (s *server) listEnvironmentRuntimeVariables(ctx context.Context, org, env slug.Slug, params api.ListEnvironmentRuntimeVariablesParams) (api.RuntimeVariableListResponse, error) {
	response, err := s.environmentsService.ListRuntimeVariables(ctx, org, env, toEnvironmentRuntimeVariablesListRequest(params))
	if err != nil {
		return api.RuntimeVariableListResponse{}, err
	}
	variables := make([]api.RuntimeVariable, 0, len(response.Items))
	for _, variable := range response.Items {
		variables = append(variables, runtimeVariableToHTTP(variable))
	}

	return api.RuntimeVariableListResponse{
		RuntimeVariables: variables,
		HasMore:          response.HasMore,
		NextCursor:       response.NextCursor,
		PrevCursor:       response.PrevCursor,
	}, nil
}

func (s *server) GetEnvironmentRuntimeVariable(
	c fiber.Ctx,
	slugParam api.SlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
	runtimeVariableKeyParam api.RuntimeVariableKeyParam,
) error {
	orgSlug, environmentSlug, err := parseEnvironmentPath(slugParam, environmentSlugParam)
	if err != nil {
		return err
	}

	if err := s.canOrg(c, orgSlug, model.Read, model.ResourceEnvironments); err != nil {
		return err
	}

	variable, err := s.getEnvironmentRuntimeVariable(c.Context(), orgSlug, environmentSlug, runtimeVariableKeyParam)
	if err != nil {
		return mapServiceError(err)
	}

	return c.JSON(variable)
}

func (s *server) getEnvironmentRuntimeVariable(ctx context.Context, org, env slug.Slug, key string) (api.RuntimeVariable, error) {
	variable, err := s.environmentsService.GetRuntimeVariable(ctx, org, env, key)
	if err != nil {
		return api.RuntimeVariable{}, err
	}
	return runtimeVariableToHTTP(*variable), nil
}

func (s *server) UpsertEnvironmentRuntimeVariable(
	c fiber.Ctx,
	slugParam api.SlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
	runtimeVariableKeyParam api.RuntimeVariableKeyParam,
) error {
	orgSlug, environmentSlug, err := parseEnvironmentPath(slugParam, environmentSlugParam)
	if err != nil {
		return err
	}

	if err := s.canOrg(c, orgSlug, model.Update, model.ResourceEnvironments); err != nil {
		return err
	}

	var req api.UpsertRuntimeVariable
	if err := c.Bind().Body(&req); err != nil {
		return apierror.InvalidRequestBody()
	}
	input, err := upsertRuntimeVariableFromHTTP(runtimeVariableKeyParam, req)
	if err != nil {
		return err
	}
	variable, err := s.upsertEnvironmentRuntimeVariable(c.Context(), orgSlug, environmentSlug, input)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(variable)
}

func upsertRuntimeVariableFromHTTP(key string, req api.UpsertRuntimeVariable) (model.UpsertRuntimeVariable, error) {
	if req.Value == "" {
		return model.UpsertRuntimeVariable{}, apierror.ValidationFailed("runtime variable value is required")
	}

	valueType, err := model.RuntimeVariableValueTypeString(string(req.ValueType))
	if err != nil {
		return model.UpsertRuntimeVariable{}, apierror.ValidationFailed(fmt.Sprintf("Invalid runtime variable value type: %v", err))
	}
	var confirmation *slug.Slug
	if err := protectedConfirmationFromNullableSlug(req.ProtectedEnvironmentConfirmation, &confirmation); err != nil {
		return model.UpsertRuntimeVariable{}, apierror.ValidationFailed(fmt.Sprintf("Invalid protected environment confirmation: %v", err))
	}
	return model.UpsertRuntimeVariable{
		Key: key, ValueType: valueType, Value: req.Value, Description: runtimeVariableDescriptionFromHTTP(req.Description),
		ProtectedEnvironmentConfirmation: confirmation,
	}, nil
}

func (s *server) upsertEnvironmentRuntimeVariable(ctx context.Context, org, env slug.Slug, input model.UpsertRuntimeVariable) (api.RuntimeVariable, error) {
	variable, err := s.environmentsService.UpsertRuntimeVariable(ctx, org, env, input, reqctx.AuditActor(ctx))
	if err != nil {
		return api.RuntimeVariable{}, err
	}
	return runtimeVariableToHTTP(*variable), nil
}

func (s *server) DeleteEnvironmentRuntimeVariable(
	c fiber.Ctx,
	slugParam api.SlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
	runtimeVariableKeyParam api.RuntimeVariableKeyParam,
	params api.DeleteEnvironmentRuntimeVariableParams,
) error {
	orgSlug, environmentSlug, err := parseEnvironmentPath(slugParam, environmentSlugParam)
	if err != nil {
		return err
	}

	if err := s.canOrg(c, orgSlug, model.Delete, model.ResourceEnvironments); err != nil {
		return err
	}
	var confirmation *slug.Slug
	if err := protectedConfirmationFromParam(params.ProtectedEnvironmentConfirmation, &confirmation); err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid protected environment confirmation: %v", err))
	}

	if err := s.deleteEnvironmentRuntimeVariable(c.Context(), orgSlug, environmentSlug, runtimeVariableKeyParam, confirmation); err != nil {
		return mapServiceError(err)
	}

	return c.SendStatus(fiber.StatusNoContent)
}

func (s *server) deleteEnvironmentRuntimeVariable(ctx context.Context, org, env slug.Slug, key string, confirmation *slug.Slug) error {
	return s.environmentsService.DeleteRuntimeVariable(ctx, org, env, key, confirmation, reqctx.AuditActor(ctx))
}

func (s *server) ListEnvironmentSecrets(
	c fiber.Ctx,
	slugParam api.SlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
	params api.ListEnvironmentSecretsParams,
) error {
	orgSlug, environmentSlug, err := parseEnvironmentPath(slugParam, environmentSlugParam)
	if err != nil {
		return err
	}

	if err := s.canOrg(c, orgSlug, model.Read, model.ResourceEnvironments); err != nil {
		return err
	}

	response, err := s.listEnvironmentSecrets(c.Context(), orgSlug, environmentSlug, params)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(response)
}

func (s *server) listEnvironmentSecrets(ctx context.Context, org, env slug.Slug, params api.ListEnvironmentSecretsParams) (api.EnvironmentSecretListResponse, error) {
	response, err := s.environmentsService.ListEnvironmentSecrets(ctx, org, env, toEnvironmentSecretsListRequest(params))
	if err != nil {
		return api.EnvironmentSecretListResponse{}, err
	}
	secrets := make([]api.EnvironmentSecret, 0, len(response.Items))
	for _, secret := range response.Items {
		secrets = append(secrets, environmentSecretToHTTP(secret))
	}

	return api.EnvironmentSecretListResponse{
		EnvironmentSecrets: secrets,
		HasMore:            response.HasMore,
		NextCursor:         response.NextCursor,
		PrevCursor:         response.PrevCursor,
	}, nil
}

func (s *server) GetEnvironmentSecret(
	c fiber.Ctx,
	slugParam api.SlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
	environmentSecretKeyParam api.EnvironmentSecretKeyParam,
) error {
	orgSlug, environmentSlug, err := parseEnvironmentPath(slugParam, environmentSlugParam)
	if err != nil {
		return err
	}

	if err := s.canOrg(c, orgSlug, model.Read, model.ResourceEnvironments); err != nil {
		return err
	}

	secret, err := s.getEnvironmentSecret(c.Context(), orgSlug, environmentSlug, environmentSecretKeyParam)
	if err != nil {
		return mapServiceError(err)
	}

	return c.JSON(secret)
}

func (s *server) getEnvironmentSecret(ctx context.Context, org, env slug.Slug, key string) (api.EnvironmentSecret, error) {
	secret, err := s.environmentsService.GetEnvironmentSecret(ctx, org, env, key)
	if err != nil {
		return api.EnvironmentSecret{}, err
	}
	return environmentSecretToHTTP(*secret), nil
}

func (s *server) UpsertEnvironmentSecret(
	c fiber.Ctx,
	slugParam api.SlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
	environmentSecretKeyParam api.EnvironmentSecretKeyParam,
) error {
	orgSlug, environmentSlug, err := parseEnvironmentPath(slugParam, environmentSlugParam)
	if err != nil {
		return err
	}

	if err := s.canOrg(c, orgSlug, model.Update, model.ResourceEnvironments); err != nil {
		return err
	}

	var req api.UpsertEnvironmentSecret
	if err := c.Bind().Body(&req); err != nil {
		return apierror.InvalidRequestBody()
	}
	if req.Value == nil || *req.Value == "" {
		return apierror.ValidationFailed("environment secret value is required")
	}
	var confirmation *slug.Slug
	if err := protectedConfirmationFromNullableSlug(req.ProtectedEnvironmentConfirmation, &confirmation); err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid protected environment confirmation: %v", err))
	}

	secret, err := s.environmentsService.UpsertEnvironmentSecret(
		c.Context(),
		orgSlug,
		environmentSlug,
		model.UpsertEnvironmentSecret{
			Key:                              environmentSecretKeyParam,
			Value:                            *req.Value,
			Description:                      environmentSecretDescriptionFromHTTP(req.Description),
			ProtectedEnvironmentConfirmation: confirmation,
		},
		s.eventActor(c),
	)
	if err != nil {
		return mapServiceError(err)
	}

	return c.JSON(environmentSecretToHTTP(*secret))
}

func (s *server) DeleteEnvironmentSecret(
	c fiber.Ctx,
	slugParam api.SlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
	environmentSecretKeyParam api.EnvironmentSecretKeyParam,
	params api.DeleteEnvironmentSecretParams,
) error {
	orgSlug, environmentSlug, err := parseEnvironmentPath(slugParam, environmentSlugParam)
	if err != nil {
		return err
	}

	if err := s.canOrg(c, orgSlug, model.Delete, model.ResourceEnvironments); err != nil {
		return err
	}
	var confirmation *slug.Slug
	if err := protectedConfirmationFromParam(params.ProtectedEnvironmentConfirmation, &confirmation); err != nil {
		return apierror.ValidationFailed(fmt.Sprintf("Invalid protected environment confirmation: %v", err))
	}

	if err := s.deleteEnvironmentSecret(c.Context(), orgSlug, environmentSlug, environmentSecretKeyParam, confirmation); err != nil {
		return mapServiceError(err)
	}

	return c.SendStatus(fiber.StatusNoContent)
}

func (s *server) deleteEnvironmentSecret(ctx context.Context, org, env slug.Slug, key string, confirmation *slug.Slug) error {
	return s.environmentsService.DeleteEnvironmentSecret(ctx, org, env, key, confirmation, reqctx.AuditActor(ctx))
}

func environmentToHTTP(environment model.Environment) api.Environment {
	return api.Environment{
		Slug:         environment.Slug.String(),
		Name:         environment.Name,
		Description:  environmentDescriptionToHTTP(environment.Description),
		Color:        environmentColorToHTTP(environment.Color),
		Protected:    environment.Protected,
		DeletedAt:    nullableTimestampToHTTP(environment.DeletedAt),
		DeleteReason: environment.DeleteReason,
		CreatedAt:    environment.CreatedAt,
		UpdatedAt:    environment.UpdatedAt,
	}
}

func projectEnvironmentToHTTP(projectEnvironment model.ProjectEnvironment) api.ProjectEnvironment {
	return api.ProjectEnvironment{
		EnvironmentSlug:        projectEnvironment.Environment.Slug.String(),
		EnvironmentName:        projectEnvironment.Environment.Name,
		EnvironmentDescription: environmentDescriptionToHTTP(projectEnvironment.Environment.Description),
		EnvironmentColor:       environmentColorToHTTP(projectEnvironment.Environment.Color),
		EnvironmentProtected:   projectEnvironment.Environment.Protected,
		IsDefault:              projectEnvironment.IsDefault,
		EnabledAt:              projectEnvironment.EnabledAt,
		UpdatedAt:              projectEnvironment.UpdatedAt,
	}
}

func runtimeVariableToHTTP(variable model.RuntimeVariable) api.RuntimeVariable {
	return api.RuntimeVariable{
		EnvironmentSlug: variable.EnvironmentSlug.String(),
		Key:             variable.Key,
		ValueType:       api.RuntimeVariableValueType(variable.ValueType.String()),
		Value:           variable.Value,
		Description:     runtimeVariableDescriptionToHTTP(variable.Description),
		CreatedAt:       variable.CreatedAt,
		UpdatedAt:       variable.UpdatedAt,
	}
}

func environmentSecretToHTTP(secret model.EnvironmentSecret) api.EnvironmentSecret {
	return api.EnvironmentSecret{
		EnvironmentSlug: secret.EnvironmentSlug.String(),
		Key:             secret.Key,
		Description:     environmentSecretDescriptionToHTTP(secret.Description),
		CreatedAt:       secret.CreatedAt,
		UpdatedAt:       secret.UpdatedAt,
	}
}

// environmentColorFromHTTP translates API palette values into the domain enum.
func environmentColorFromHTTP(value api.EnvironmentColor) (model.EnvironmentColor, error) {
	color, err := model.EnvironmentColorString(string(value))
	if err != nil || color == model.EnvironmentColorUnknown {
		return model.EnvironmentColorUnknown, xerror.InvalidInput(xerror.Environment).
			Detailf("unsupported environment color %q", value)
	}
	return color, nil
}

// environmentColorToHTTP serializes domain palette values and neutralizes invalid internal data.
func environmentColorToHTTP(value model.EnvironmentColor) api.EnvironmentColor {
	if !value.IsAEnvironmentColor() || value == model.EnvironmentColorUnknown {
		return api.EnvironmentColorGray
	}
	return api.EnvironmentColor(value.String())
}

func environmentDescriptionFromHTTP(value *api.EnvironmentDescription) *string {
	if value == nil {
		return nil
	}
	return value
}

func environmentDescriptionToHTTP(value *string) *api.EnvironmentDescription {
	if value == nil {
		return nil
	}
	return value
}

func runtimeVariableDescriptionFromHTTP(value *api.RuntimeVariableDescription) *string {
	if value == nil {
		return nil
	}
	return value
}

func runtimeVariableDescriptionToHTTP(value *string) *api.RuntimeVariableDescription {
	if value == nil {
		return nil
	}
	return value
}

func environmentSecretDescriptionFromHTTP(value *api.EnvironmentSecretDescription) *string {
	if value == nil {
		return nil
	}
	return value
}

func environmentSecretDescriptionToHTTP(value *string) *api.EnvironmentSecretDescription {
	if value == nil {
		return nil
	}
	return value
}

func protectedConfirmationFromNullableSlug(value *api.NullableSlug, target **slug.Slug) error {
	if value == nil {
		return nil
	}
	parsed, err := slug.New(*value)
	if err != nil {
		return err
	}
	*target = &parsed
	return nil
}

func protectedConfirmationFromParam(value *api.ProtectedEnvironmentConfirmationParam, target **slug.Slug) error {
	if value == nil {
		return nil
	}
	parsed, err := slug.New(*value)
	if err != nil {
		return err
	}
	*target = &parsed
	return nil
}

func nullableTimestampToHTTP(value *time.Time) *api.NullableTimestamp {
	if value == nil {
		return nil
	}
	return value
}

func parseEnvironmentPath(
	slugParam api.SlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
) (slug.Slug, slug.Slug, error) {
	orgSlug, err := slug.New(slugParam)
	if err != nil {
		return "", "", apierror.ValidationFailed(fmt.Sprintf("Invalid organization slug: %v", err))
	}

	environmentSlug, err := slug.New(environmentSlugParam)
	if err != nil {
		return "", "", apierror.ValidationFailed(fmt.Sprintf("Invalid environment slug: %v", err))
	}

	return orgSlug, environmentSlug, nil
}

func parseProjectEnvironmentPath(
	slugParam api.SlugParam,
	projectSlugParam api.ProjectSlugParam,
	environmentSlugParam api.EnvironmentSlugParam,
) (slug.Slug, slug.Slug, slug.Slug, error) {
	orgSlug, projectSlug, err := parseProjectPath(slugParam, projectSlugParam)
	if err != nil {
		return "", "", "", err
	}

	environmentSlug, err := slug.New(environmentSlugParam)
	if err != nil {
		return "", "", "", apierror.ValidationFailed(fmt.Sprintf("Invalid environment slug: %v", err))
	}

	return orgSlug, projectSlug, environmentSlug, nil
}
