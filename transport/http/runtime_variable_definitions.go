package http

import (
	"context"

	"github.com/gofiber/fiber/v3"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

func (s *server) CompareRuntimeVariables(c fiber.Ctx, org api.SlugParam, params api.CompareRuntimeVariablesParams) error {
	orgSlug, err := slug.New(org)
	if err != nil {
		return apierror.ValidationFailed("Invalid organization slug")
	}
	if err := s.canOrg(c, orgSlug, model.Read, model.ResourceEnvironments); err != nil {
		return err
	}
	response, err := s.compareRuntimeVariables(c.Context(), orgSlug, params)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(response)
}

func (s *server) compareRuntimeVariables(ctx context.Context, org slug.Slug, params api.CompareRuntimeVariablesParams) (api.RuntimeVariableComparison, error) {
	var keys []string
	if params.UsedKey != nil {
		keys = *params.UsedKey
	}
	comparison, err := s.environmentsService.CompareRuntimeVariables(ctx, org, keys)
	if err != nil {
		return api.RuntimeVariableComparison{}, err
	}
	response := api.RuntimeVariableComparison{
		Environments: make([]api.Slug, len(comparison.Environments)),
		Rows:         make([]api.RuntimeVariableComparisonRow, len(comparison.Rows)),
	}
	for i, environment := range comparison.Environments {
		response.Environments[i] = environment.String()
	}
	for i, row := range comparison.Rows {
		mapped := api.RuntimeVariableComparisonRow{
			Key: row.Key, Used: row.Used, Cells: make([]api.RuntimeVariableComparisonCell, len(row.Cells)),
		}
		if row.Definition != nil {
			definition := runtimeVariableDefinitionToHTTP(*row.Definition)
			mapped.Definition = &definition
		}
		for j, cell := range row.Cells {
			mapped.Cells[j] = api.RuntimeVariableComparisonCell{
				Source: api.RuntimeVariableComparisonCellSource(cell.Source), Required: cell.Required,
				TypeMismatch: cell.TypeMismatch, Blocked: cell.Blocked(),
			}
			if cell.Variable != nil {
				variable := runtimeVariableToHTTP(*cell.Variable)
				mapped.Cells[j].Variable = &variable
			}
		}
		response.Rows[i] = mapped
	}
	return response, nil
}

func (s *server) UpsertRuntimeVariableDefinition(c fiber.Ctx, org api.SlugParam, key api.RuntimeVariableKeyParam) error {
	orgSlug, err := slug.New(org)
	if err != nil {
		return apierror.ValidationFailed("Invalid organization slug")
	}
	if err := s.canOrg(c, orgSlug, model.Update, model.ResourceEnvironments); err != nil {
		return err
	}
	var req struct {
		api.UpsertRuntimeVariableDefinition
		Required *bool `json:"required"`
	}
	if err := c.Bind().Body(&req); err != nil {
		return apierror.InvalidRequestBody()
	}
	if req.Required == nil {
		return apierror.ValidationFailed("Required must be supplied as true or false")
	}
	req.UpsertRuntimeVariableDefinition.Required = *req.Required
	input, confirmations, err := runtimeVariableDefinitionFromHTTP(key, req.UpsertRuntimeVariableDefinition)
	if err != nil {
		return err
	}
	definition, err := s.upsertRuntimeVariableDefinition(c.Context(), orgSlug, input, confirmations)
	if err != nil {
		return mapServiceError(err)
	}
	return c.JSON(definition)
}

func runtimeVariableDefinitionFromHTTP(key string, req api.UpsertRuntimeVariableDefinition) (model.RuntimeVariableDefinition, []slug.Slug, error) {
	valueType, err := model.RuntimeVariableValueTypeString(string(req.ValueType))
	if err != nil {
		return model.RuntimeVariableDefinition{}, nil, apierror.ValidationFailed("Invalid runtime variable value type")
	}
	confirmations, err := runtimeVariableDefinitionConfirmations(req.ProtectedEnvironmentConfirmations)
	if err != nil {
		return model.RuntimeVariableDefinition{}, nil, err
	}
	return model.RuntimeVariableDefinition{
		Key: key, CreateOnly: req.CreateOnly != nil && *req.CreateOnly, ValueType: valueType, Description: req.Description, Required: req.Required, DefaultValue: req.DefaultValue,
	}, confirmations, nil
}

func (s *server) upsertRuntimeVariableDefinition(ctx context.Context, org slug.Slug, input model.RuntimeVariableDefinition, confirmations []slug.Slug) (api.RuntimeVariableDefinition, error) {
	definition, err := s.environmentsService.UpsertRuntimeVariableDefinition(ctx, org, input, confirmations, reqctx.AuditActor(ctx))
	if err != nil {
		return api.RuntimeVariableDefinition{}, err
	}
	return runtimeVariableDefinitionToHTTP(*definition), nil
}

func (s *server) DeleteRuntimeVariableDefinition(c fiber.Ctx, org api.SlugParam, key api.RuntimeVariableKeyParam, params api.DeleteRuntimeVariableDefinitionParams) error {
	orgSlug, err := slug.New(org)
	if err != nil {
		return apierror.ValidationFailed("Invalid organization slug")
	}
	if err := s.canOrg(c, orgSlug, model.Delete, model.ResourceEnvironments); err != nil {
		return err
	}
	confirmations, err := runtimeVariableDefinitionConfirmations(params.ProtectedEnvironmentConfirmations)
	if err != nil {
		return err
	}
	if err := s.deleteRuntimeVariableDefinition(c.Context(), orgSlug, key, confirmations); err != nil {
		return mapServiceError(err)
	}
	return c.SendStatus(fiber.StatusNoContent)
}

func (s *server) deleteRuntimeVariableDefinition(ctx context.Context, org slug.Slug, key string, confirmations []slug.Slug) error {
	return s.environmentsService.DeleteRuntimeVariableDefinition(ctx, org, key, confirmations, reqctx.AuditActor(ctx))
}

func runtimeVariableDefinitionConfirmations(values *[]api.Slug) ([]slug.Slug, error) {
	if values == nil {
		return nil, nil
	}
	result := make([]slug.Slug, len(*values))
	for i, value := range *values {
		parsed, err := slug.New(value)
		if err != nil {
			return nil, apierror.ValidationFailed("Invalid protected environment confirmation")
		}
		result[i] = parsed
	}
	return result, nil
}

func runtimeVariableDefinitionToHTTP(definition model.RuntimeVariableDefinition) api.RuntimeVariableDefinition {
	return api.RuntimeVariableDefinition{
		Key: definition.Key, ValueType: api.RuntimeVariableValueType(definition.ValueType.String()),
		Description: definition.Description, Required: definition.Required, DefaultValue: definition.DefaultValue,
	}
}
