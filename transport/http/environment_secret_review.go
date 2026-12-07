package http

import (
	"context"
	"fmt"

	"github.com/gofiber/fiber/v3"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func (s *server) PrepareEnvironmentSecret(c fiber.Ctx, orgParam api.SlugParam, environmentParam api.EnvironmentSlugParam, key api.EnvironmentSecretKeyParam) error {
	c.Set(fiber.HeaderCacheControl, "no-store")
	org, err := slug.New(orgParam)
	if err != nil {
		return apierror.ValidationFailed("Invalid organization slug")
	}
	target, err := mcpEnvironmentKeyTarget(environmentParam, key, "environment_secrets_upsert")
	if err != nil {
		return apierror.ValidationFailed("Invalid environment or secret key")
	}
	if err := s.authorizeOrgTarget(c, org, model.Update, model.ResourceEnvironments, target, true); err != nil {
		return err
	}
	review, err := s.environmentSecretReview(c.Context(), org, target)
	if err != nil {
		var apiErr *apierror.Error
		if xerror.As(err, &apiErr) {
			return apiErr
		}
		return mapServiceErrorContext(c.Context(), err)
	}
	return c.JSON(review)
}

func (s *server) environmentSecretReviewAuthority() (string, bool) {
	authority, ok := httpsecurity.MCPOAuthAuthority(s.frontendURL)
	return authority, ok && s.environmentsService != nil && s.admissionService != nil
}

func (s *server) environmentSecretReview(ctx context.Context, org slug.Slug, target model.AuthorizationTarget) (api.EnvironmentSecretReview, error) {
	authority, available := s.environmentSecretReviewAuthority()
	if !available {
		return api.EnvironmentSecretReview{}, apierror.New(fiber.StatusServiceUnavailable, "ENVIRONMENT_SECRET_REVIEW_UNAVAILABLE", "The first-party environment secret form is unavailable")
	}
	env, err := s.getEnvironment(ctx, org, target.EnvironmentSlug)
	if err != nil {
		return api.EnvironmentSecretReview{}, err
	}
	return api.EnvironmentSecretReview{
		ReviewUrl: fmt.Sprintf("https://%s/orgs/%s/environments/%s/secrets/%s/review", authority, org, target.EnvironmentSlug, target.Slug),
		Protected: env.Protected,
	}, nil
}
