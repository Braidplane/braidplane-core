package http

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/gofiber/fiber/v3"
)

func (s *server) PrepareDataSourceWriteModeRestoration(c fiber.Ctx, orgParam api.SlugParam, sourceParam api.DataSourceSlugParam) error {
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
	review, err := s.dataSourceWriteModeReview(c.Context(), org, source)
	if err != nil {
		return mapServiceErrorContext(c.Context(), err)
	}
	return c.JSON(review)
}

func (s *server) dataSourceWriteModeReview(ctx context.Context, org, source slug.Slug) (api.DataSourceWriteModeReview, error) {
	authority, available := s.dataSourceSetupAuthority()
	if !available {
		return api.DataSourceWriteModeReview{}, apierror.New(fiber.StatusServiceUnavailable, "WRITE_MODE_REVIEW_UNAVAILABLE", "The first-party write-mode review is unavailable")
	}
	ds, err := s.datasourcesService.FindBySlug(ctx, org, source)
	if err != nil {
		return api.DataSourceWriteModeReview{}, err
	}
	if !ds.ReadOnly {
		return api.DataSourceWriteModeReview{}, datasourcessvc.ErrConnectionTestConflict.WithPublicDetail("The saved data source is already writable.")
	}
	var requiresGoogleConsent *bool
	if ds.CanRequestBigQueryWrites() {
		requiresGoogleConsent = new(true)
	} else if err := ds.CheckWriteGrant(); err != nil {
		return api.DataSourceWriteModeReview{}, err
	}
	descriptor, known := s.connectorRegistry.Capability(ds.Type)
	if !known || descriptor.ForcedReadOnly || !descriptor.SupportsPipelineSink {
		return api.DataSourceWriteModeReview{}, apierror.New(fiber.StatusServiceUnavailable, "WRITE_MODE_REVIEW_UNAVAILABLE", "The saved connector is read-only")
	}
	provider := ""
	if ds.Credential != nil {
		provider = ds.Credential.OAuth.Provider
	}
	if err := s.connectorRegistry.Require(ds.Type, connector.StoredMethod(ds.Type, provider)); err != nil {
		return api.DataSourceWriteModeReview{}, err
	}
	digest := ds.WriteModeReviewDigest(org)
	query := url.Values{"review": {digest}}
	return api.DataSourceWriteModeReview{
		RequiresGoogleConsent: requiresGoogleConsent,
		ReviewDigest:          digest,
		ReviewUrl:             fmt.Sprintf("https://%s/orgs/%s/data-sources/%s/restore-write-mode/review?%s", authority, org, source, query.Encode()),
	}, nil
}

func (s *server) prepareMCPDataSourceWriteModeReview(raw json.RawMessage) (MCPInvocation, error) {
	target, err := mcpDataSourceTarget(raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceDataSources, Target: target, skipWriteAdmission: true,
		AdditionalChecks: []MCPAdditionalCheck{{Action: model.Read, Target: target}},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.dataSourceWriteModeReview(ctx, org, target.Slug)
		},
	}, nil
}
