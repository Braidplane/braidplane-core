package http

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/gofiber/fiber/v3"
)

func (s *server) snowflakeActivationAuthority() (string, bool) {
	authority, available := s.dataSourceSetupAuthority()
	return authority, available && s.snowflakeOnboardingAvailable()
}

func (s *server) PrepareSnowflakeDataSourceActivation(c fiber.Ctx, orgParam api.SlugParam, sourceParam api.DataSourceSlugParam) error {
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
	review, err := s.snowflakeActivationReview(c.Context(), org, source)
	if err != nil {
		var unavailable *apierror.Error
		if xerror.As(err, &unavailable) {
			return unavailable
		}
		return mapServiceErrorContext(c.Context(), err)
	}
	return c.JSON(review)
}

func (s *server) ConfirmSnowflakeDataSourceActivation(c fiber.Ctx, orgParam api.SlugParam, sourceParam api.DataSourceSlugParam) error {
	c.Set(fiber.HeaderCacheControl, "no-store")
	switch s.authenticatedSource(c) {
	case "":
		return apierror.Unauthorized()
	case authorization.SourceSession:
	default:
		return apierror.UserPrincipalRequired()
	}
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
	if _, available := s.snowflakeActivationAuthority(); !available {
		return snowflakeActivationUnavailable()
	}
	var confirmation api.SnowflakeDataSourceActivationConfirmation
	if err := c.Bind().Body(&confirmation); err != nil {
		return apierror.InvalidRequestBody()
	}
	digest, valid := strings.CutPrefix(confirmation.ReviewDigest, "sha256:")
	if !valid || len(digest) != 64 {
		return apierror.InvalidRequestBody()
	}
	if _, err := hex.DecodeString(digest); err != nil {
		return apierror.InvalidRequestBody()
	}
	if err := chargeAuthorizedOrganizationAbuseControl(c, org.String(), "connector.connection_test", false); err != nil {
		return err
	}
	if _, err := s.datasourcesService.Update(c.Context(), org, source, s.eventActor(c), &datasourcessvc.UpdateParams{
		IsActive: new(true), SnowflakeActivationReviewDigest: confirmation.ReviewDigest,
	}); err != nil {
		return mapServiceErrorContext(c.Context(), err)
	}
	return c.Status(fiber.StatusOK).Send(nil)
}

func snowflakeActivationUnavailable() *apierror.Error {
	return apierror.New(fiber.StatusServiceUnavailable, "SNOWFLAKE_ACTIVATION_UNAVAILABLE", "The first-party Snowflake activation review is unavailable")
}

func (s *server) snowflakeActivationReview(ctx context.Context, org, source slug.Slug) (api.SnowflakeDataSourceActivationReview, error) {
	authority, available := s.snowflakeActivationAuthority()
	if !available {
		return api.SnowflakeDataSourceActivationReview{}, snowflakeActivationUnavailable()
	}
	ds, err := s.datasourcesService.FindBySlug(ctx, org, source)
	if err != nil {
		return api.SnowflakeDataSourceActivationReview{}, err
	}
	if ds.Type != model.DataSourceTypeSnowflake {
		return api.SnowflakeDataSourceActivationReview{}, datasourcessvc.ErrDataSourceNotFound
	}
	onboarding, err := s.datasourcesService.GetSnowflakeOnboarding(ctx, org, source)
	if err != nil {
		return api.SnowflakeDataSourceActivationReview{}, err
	}
	if ds.IsActive || !onboarding.ActivationRequired() {
		return api.SnowflakeDataSourceActivationReview{}, datasourcessvc.ErrConnectionTestConflict.WithPublicDetail("The connection is active or provisioning has already been requested.")
	}
	digest := ds.SnowflakeActivationReviewDigest(org, onboarding.Issuer)
	query := url.Values{"review": {digest}}
	return api.SnowflakeDataSourceActivationReview{
		ReviewDigest: digest,
		ReviewUrl:    fmt.Sprintf("https://%s/orgs/%s/data-sources/%s/activate-snowflake/review?%s", authority, org, source, query.Encode()),
	}, nil
}

func (s *server) prepareMCPSnowflakeDataSourceActivation(raw json.RawMessage) (MCPInvocation, error) {
	target, err := mcpDataSourceTarget(raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceDataSources, Target: target, skipWriteAdmission: true,
		AdditionalChecks: []MCPAdditionalCheck{{Action: model.Read, Target: target}},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.snowflakeActivationReview(ctx, org, target.Slug)
		},
	}, nil
}
