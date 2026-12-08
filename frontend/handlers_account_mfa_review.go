package frontend

import (
	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
	"github.com/Braidplane/braidplane-core/frontend/views"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/gofiber/fiber/v3"
)

const accountEmailMFAReviewRoute = "/account/security/mfa/review/:userSlug/:change"

func (r *Router) handleAccountEmailMFAReview(c fiber.Ctx) error {
	protectFirstPartyForm(c)
	userSlug, err := slug.New(c.Params("userSlug"))
	change := c.Params("change")
	if err != nil || (change != "enable" && change != "disable") {
		return c.SendStatus(fiber.StatusNotFound)
	}
	cookie := c.Get(fiber.HeaderCookie)
	user, status, _, err := r.getProfileViaAPI(c.Context(), cookie)
	if status == fiber.StatusUnauthorized {
		return redirectToLogin(c, c.Path())
	}
	if err != nil || user == nil {
		return c.SendStatus(fiber.StatusBadGateway)
	}
	if user.Slug != userSlug.String() {
		return c.SendStatus(fiber.StatusNotFound)
	}
	enabled := change == "enable"
	if c.Method() == fiber.MethodPost {
		_, status, response, err := r.updateProfileViaAPI(c.Context(), cookie, api.UpdateUserProfile{MfaEmailEnabled: &enabled})
		if status == fiber.StatusUnauthorized {
			return redirectToLogin(c, c.Path())
		}
		if err != nil {
			c.Status(status)
			message := messageFromErrorResponse(response)
			if message == "" {
				message = "Email MFA settings could not be updated."
			}
			reauthenticationURL := ""
			if response != nil && response.Error.Code == "RECENT_AUTHENTICATION_REQUIRED" {
				reauthenticationURL = loginRedirectPath(c.Path())
			}
			return renderTempl(c, views.AccountEmailMFAReview(c.Path(), string(user.Email), enabled, message, reauthenticationURL, false))
		}
		return renderTempl(c, views.AccountEmailMFAReview(c.Path(), string(user.Email), enabled, "", "", true))
	}
	return renderTempl(c, views.AccountEmailMFAReview(c.Path(), string(user.Email), enabled, "", "", false))
}
