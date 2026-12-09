package frontend

import (
	"encoding/hex"
	"net/http"
	"net/url"
	"strings"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
	"github.com/Braidplane/braidplane-core/frontend/views"
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/gofiber/fiber/v3"
)

const snowflakeActivationReviewRoute = "/orgs/:slug/data-sources/:dsSlug/activate-snowflake/review"

func (r *Router) handleSnowflakeActivationReview(c fiber.Ctx) error {
	protectFirstPartyForm(c)
	org, orgErr := slug.New(c.Params("slug"))
	source, sourceErr := slug.New(c.Params("dsSlug"))
	review := c.Query("review")
	hexDigest, valid := strings.CutPrefix(review, "sha256:")
	if orgErr != nil || sourceErr != nil || !valid || len(hexDigest) != 64 {
		return c.SendStatus(http.StatusBadRequest)
	}
	if _, err := hex.DecodeString(hexDigest); err != nil {
		return c.SendStatus(http.StatusBadRequest)
	}
	href := c.Path() + "?" + (url.Values{"review": {review}}).Encode()
	editor := frontendRequestEditor(c.Context(), c.Get(fiber.HeaderCookie))
	if c.Method() == http.MethodPost {
		response, err := r.apiClient.ConfirmSnowflakeDataSourceActivationWithResponse(c.Context(), org.String(), source.String(), api.ConfirmSnowflakeDataSourceActivationJSONRequestBody{ReviewDigest: review}, editor)
		if err != nil {
			return c.SendStatus(http.StatusBadGateway)
		}
		switch response.StatusCode() {
		case http.StatusUnauthorized:
			return redirectToLogin(c, href)
		case http.StatusOK:
			return renderTempl(c, views.SnowflakeActivationReview(org.String(), source.String(), href, "", "Provisioning requested. Follow the Snowflake onboarding instructions, then verify the connection."))
		case http.StatusConflict:
			c.Status(http.StatusConflict)
			return renderTempl(c, views.SnowflakeActivationReview(org.String(), source.String(), href, "", "The source or workload identity state changed. Reopen the activation review."))
		default:
			return c.SendStatus(response.StatusCode())
		}
	}
	response, err := r.apiClient.PrepareSnowflakeDataSourceActivationWithResponse(c.Context(), org.String(), source.String(), editor)
	if err != nil {
		return c.SendStatus(http.StatusBadGateway)
	}
	switch {
	case response.StatusCode() == http.StatusUnauthorized:
		return redirectToLogin(c, href)
	case response.JSON200 == nil:
		return c.SendStatus(response.StatusCode())
	case response.JSON200.ReviewDigest != review:
		c.Status(http.StatusConflict)
		return renderTempl(c, views.SnowflakeActivationReview(org.String(), source.String(), href, "", "The source changed. Request a new Snowflake activation review."))
	default:
		return renderTempl(c, views.SnowflakeActivationReview(org.String(), source.String(), href, httpsecurity.CSRFTokenFromContext(c.Context()), ""))
	}
}
