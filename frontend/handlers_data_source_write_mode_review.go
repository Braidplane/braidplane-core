package frontend

import (
	"encoding/hex"
	"net/http"
	"net/url"
	"strings"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
	"github.com/Braidplane/braidplane-core/frontend/views"
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
	"github.com/Braidplane/braidplane-core/pkg/ptr"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/gofiber/fiber/v3"
)

const dataSourceWriteModeReviewRoute = "/orgs/:slug/data-sources/:dsSlug/restore-write-mode/review"

func (r *Router) handleDataSourceWriteModeReview(c fiber.Ctx) error {
	protectFirstPartyForm(c)
	org, orgErr := slug.New(c.Params("slug"))
	source, sourceErr := slug.New(c.Params("dsSlug"))
	review := c.Query("review")
	fromSettings := c.Method() == http.MethodGet && review == "" && c.Query("intent") == string(api.EnableBigqueryWrites)
	if orgErr != nil || sourceErr != nil || (!fromSettings && !validWriteReviewDigest(review)) {
		return c.SendStatus(http.StatusBadRequest)
	}
	href := c.Path() + "?" + (url.Values{"review": {review}}).Encode()
	if fromSettings {
		href = views.BigQueryWriteReviewHref(org.String(), source.String())
	}
	render := func(outcome string) error {
		return renderTempl(c, views.DataSourceWriteModeReview(org.String(), source.String(), href, "", outcome, false))
	}
	editor := frontendRequestEditor(c.Context(), c.Get(fiber.HeaderCookie))
	if c.Method() == http.MethodPost {
		if intent := c.FormValue("intent"); intent != "" {
			if intent != string(api.EnableBigqueryWrites) {
				return c.SendStatus(http.StatusBadRequest)
			}
			install, status, _, err := r.startExistingProviderOAuthViaAPI(c.Context(), c.Get(fiber.HeaderCookie), org.String(), "bigquery", api.StartProviderConnectorInstallJSONRequestBody{
				DataSourceSlug: source.String(), Intent: api.EnableBigqueryWrites,
				WriteModeReviewDigest: &review, MoreTime: new(c.FormValue("more_time") == "true"),
			})
			if err != nil {
				if status == http.StatusUnauthorized {
					return redirectToLogin(c, href)
				}
				c.Status(status)
				if status == http.StatusConflict {
					return render("The source changed. Review write access again from Settings.")
				}
				return render("Could not start Google consent. Return to Settings to retry.")
			}
			if install.Intent != api.EnableBigqueryWrites || install.Provider != "bigquery" || install.AuthorizationUrl == "" {
				c.Status(http.StatusBadGateway)
				return render("Could not start Google consent. Return to Settings to retry.")
			}
			return redirectHTMXOrSeeOther(c, install.AuthorizationUrl)
		}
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
			return render("The source changed. Request a new write-mode review.")
		case response.JSON200 == nil || response.JSON200.ReadOnly:
			c.Status(response.StatusCode())
			return render("Core could not verify the connection. Reopen this review to check the source or retry.")
		case !response.JSON200.IsActive:
			return render("Write mode restored. Verify the connection to activate the source.")
		default:
			return render("The source is writable.")
		}
	}
	response, err := r.apiClient.PrepareDataSourceWriteModeRestorationWithResponse(c.Context(), org.String(), source.String(), editor)
	if err != nil {
		return c.SendStatus(http.StatusBadGateway)
	}
	if response.StatusCode() == http.StatusUnauthorized {
		return redirectToLogin(c, href)
	}
	if response.JSON200 == nil {
		c.Status(response.StatusCode())
		return render("Write access is unavailable. Check your permissions and the saved connection in Settings.")
	}
	google := ptr.Value(response.JSON200.RequiresGoogleConsent)
	if fromSettings && google && validWriteReviewDigest(response.JSON200.ReviewDigest) {
		review = response.JSON200.ReviewDigest
		href = c.Path() + "?" + (url.Values{"review": {review}}).Encode()
	}
	if (fromSettings && !google) || review == "" || response.JSON200.ReviewDigest != review {
		c.Status(http.StatusConflict)
		return render("The source changed. Request a new write-mode review.")
	}
	return renderTempl(c, views.DataSourceWriteModeReview(org.String(), source.String(), href, httpsecurity.CSRFTokenFromContext(c.Context()), "", google))
}

func validWriteReviewDigest(review string) bool {
	digest, valid := strings.CutPrefix(review, "sha256:")
	if !valid || len(digest) != 64 {
		return false
	}
	_, err := hex.DecodeString(digest)
	return err == nil
}
