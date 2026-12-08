package http

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/gofiber/fiber/v3"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

func (s *server) PrepareUserEmailMFAReview(c fiber.Ctx) error {
	c.Set(fiber.HeaderCacheControl, "no-store")
	user, err := s.canSessionProfile(c, model.Update)
	if err != nil {
		return err
	}
	var input struct {
		Enabled *bool `json:"enabled"`
	}
	if err := c.Bind().Body(&input); err != nil || input.Enabled == nil {
		return apierror.InvalidRequestBody()
	}
	review, err := s.userEmailMFAReview(user, *input.Enabled)
	if err != nil {
		return err
	}
	return c.JSON(review)
}

func (s *server) mcpEmailMFAReviewAvailable() bool {
	_, available := s.emailMFAReviewAuthority()
	return s.usersService != nil && available
}

func (s *server) emailMFAReviewAuthority() (string, bool) {
	return httpsecurity.MCPOAuthAuthority(s.frontendURL)
}

func (s *server) userEmailMFAReview(user slug.Slug, enabled bool) (api.UserEmailMFAReview, error) {
	authority, available := s.emailMFAReviewAuthority()
	if !available {
		return api.UserEmailMFAReview{}, apierror.New(fiber.StatusServiceUnavailable, "EMAIL_MFA_REVIEW_UNAVAILABLE", "The first-party email MFA review is unavailable")
	}
	change := "disable"
	if enabled {
		change = "enable"
	}
	return api.UserEmailMFAReview{ReviewUrl: fmt.Sprintf("https://%s/account/security/mfa/review/%s/%s", authority, user, change)}, nil
}

func (s *server) prepareMCPUserEmailMFAReview(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Body api.UserEmailMFAReviewInput `json:"body"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceProfile, skipWriteAdmission: true,
		Execute: func(ctx context.Context, _ slug.Slug) (any, error) {
			user, err := mcpAccountOwner(ctx)
			if err != nil {
				return nil, err
			}
			return s.userEmailMFAReview(user, args.Body.Enabled)
		},
	}, nil
}
