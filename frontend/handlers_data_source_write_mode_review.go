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

const dataSourceWriteModeReviewRoute = "/orgs/:slug/data-sources/:dsSlug/restore-write-mode/review"

func (r *Router) handleDataSourceWriteModeReview(c fiber.Ctx) error {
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
		response, err := r.apiClient.UpdateDataSourceWithResponse(c.Context(), org.String(), source.String(), api.UpdateDataSourceJSONRequestBody{
			ReadOnly: new(false), WriteModeReviewDigest: &review,
		}, editor)
		if err != nil {
			return c.SendStatus(http.StatusBadGateway)
		}
		switch {
		case response.StatusCode() == http.StatusUnauthorized:
			return redirectToLogin(c, href)
		case response.StatusCode() == http.StatusConflict:
			c.Status(http.StatusConflict)
			return renderTempl(c, views.DataSourceWriteModeReview(org.String(), source.String(), href, "", "The source changed. Request a new write-mode review."))
		case response.JSON200 == nil || response.JSON200.ReadOnly:
			c.Status(response.StatusCode())
			return renderTempl(c, views.DataSourceWriteModeReview(org.String(), source.String(), href, "", "Core could not verify the connection. Reopen this review to check the source or retry."))
		case !response.JSON200.IsActive:
			return renderTempl(c, views.DataSourceWriteModeReview(org.String(), source.String(), href, "", "Write mode restored. Verify the connection to activate the source."))
		default:
			return renderTempl(c, views.DataSourceWriteModeReview(org.String(), source.String(), href, "", "The source is writable."))
		}
	}
	response, err := r.apiClient.PrepareDataSourceWriteModeRestorationWithResponse(c.Context(), org.String(), source.String(), editor)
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
		return renderTempl(c, views.DataSourceWriteModeReview(org.String(), source.String(), href, "", "The source changed. Request a new write-mode review."))
	default:
		return renderTempl(c, views.DataSourceWriteModeReview(org.String(), source.String(), href, httpsecurity.CSRFTokenFromContext(c.Context()), ""))
	}
}
