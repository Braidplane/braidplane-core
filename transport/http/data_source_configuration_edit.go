package http

import (
	"context"
	"encoding/json"
	"fmt"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/gofiber/fiber/v3"
)

func (s *server) PrepareDataSourceConfigurationEdit(c fiber.Ctx, orgParam api.SlugParam, sourceParam api.DataSourceSlugParam) error {
	c.Set(fiber.HeaderCacheControl, "no-store")
	org, source, err := credentialOwnerSlugs(orgParam, sourceParam)
	if err != nil {
		return err
	}
	if err := s.canOrg(c, org, model.Update, model.ResourceDataSources); err != nil {
		return err
	}
	if err := s.canOrg(c, org, model.Read, model.ResourceDataSources); err != nil {
		return err
	}
	edit, err := s.dataSourceConfigurationEdit(c.Context(), org, source)
	if err != nil {
		var unavailable *apierror.Error
		if xerror.As(err, &unavailable) {
			return unavailable
		}
		return mapServiceErrorContext(c.Context(), err)
	}
	return c.JSON(edit)
}

func (s *server) dataSourceConfigurationEdit(ctx context.Context, org, source slug.Slug) (api.DataSourceConfigurationEdit, error) {
	authority, available := s.dataSourceSetupAuthority()
	if !available {
		return api.DataSourceConfigurationEdit{}, apierror.New(fiber.StatusServiceUnavailable, "DATA_SOURCE_SETTINGS_UNAVAILABLE", "The first-party connection settings are unavailable")
	}
	ds, err := s.datasourcesService.FindBySlug(ctx, org, source)
	if err != nil {
		return api.DataSourceConfigurationEdit{}, err
	}
	provider := ""
	if ds.Credential != nil {
		provider = ds.Credential.OAuth.Provider
	}
	if err := s.connectorRegistry.Require(ds.Type, connector.StoredMethod(ds.Type, provider)); err != nil {
		return api.DataSourceConfigurationEdit{}, err
	}
	return api.DataSourceConfigurationEdit{
		SettingsUrl: fmt.Sprintf("https://%s/orgs/%s/data-sources/%s?section=settings", authority, org, source),
	}, nil
}

func (s *server) prepareMCPDataSourceConfigurationEdit(raw json.RawMessage) (MCPInvocation, error) {
	target, err := mcpDataSourceTarget(raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceDataSources, Target: target, skipWriteAdmission: true,
		AdditionalChecks: []MCPAdditionalCheck{{Action: model.Read, Target: target}},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.dataSourceConfigurationEdit(ctx, org, target.Slug)
		},
	}, nil
}
