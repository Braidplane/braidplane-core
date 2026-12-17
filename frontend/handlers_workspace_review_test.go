package frontend

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"testing"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
	"github.com/gofiber/fiber/v3"
	"github.com/gofiber/fiber/v3/middleware/session"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func workspaceReviewApp(t *testing.T) *fiber.App {
	t.Helper()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if handleTestAdminRolePermissions(w, req) {
			return
		}
		assert.Equal(t, "/api/organizations/acme/data-sources/sheet/google-workspace/review", req.URL.Path)
		assert.Equal(t, http.MethodPost, req.Method)
		assert.NotEmpty(t, req.Header.Get("X-CSRF-Token"))
		var body api.ReviewGoogleWorkspaceAccessJSONRequestBody
		assert.NoError(t, json.NewDecoder(req.Body).Decode(&body))
		purpose, _, _ := strings.Cut(body.Ticket, ".")
		review := api.WorkspaceAccessReview{Purpose: purpose, NoticeVersion: "fixture-v2", NoticeUrl: "https://privacy.test/notice", Revision: 7, ReadOnly: true, Scopes: []string{"https://www.googleapis.com/auth/drive.file"}}
		if body.Decision == "accept" {
			if purpose == "picker" {
				review.Picker = &api.GoogleWorkspacePicker{ClientId: "fixture", AccountEmail: "member@example.test", ExpectedRevision: 7}
			} else {
				review.AuthorizationUrl = new("/synthetic-provider?state=synthetic")
			}
		}
		assert.NoError(t, json.NewEncoder(w).Encode(review))
	}))
	t.Cleanup(upstream.Close)
	store := session.NewStore()
	router, err := newHandlerTestRouter(upstream.URL, slog.New(slog.DiscardHandler), store)
	require.NoError(t, err)
	app := fiber.New()
	registerTestSessionRoute(app, store)
	router.RegisterRoutes(app, CommunityPresentation{})
	return app
}

func TestWorkspaceReviewSession(t *testing.T) {
	app := workspaceReviewApp(t)
	cookie := getAuthenticatedSessionCookie(t, app)
	const path = "/orgs/acme/data-sources/sheet/google_workspace/review"
	send := func(method, route string, form url.Values, status int) (string, http.Header) {
		t.Helper()
		req := httptest.NewRequestWithContext(t.Context(), method, route, strings.NewReader(form.Encode()))
		req.Header.Set("Cookie", cookie)
		if method == "POST" {
			req.Header.Set("Content-Type", fiber.MIMEApplicationForm)
		}
		res, err := app.Test(req)
		require.NoError(t, err)
		defer func() { require.NoError(t, res.Body.Close()) }()
		data, err := io.ReadAll(res.Body)
		require.NoError(t, err)
		require.Equal(t, status, res.StatusCode, string(data))
		return string(data), res.Header
	}
	send("GET", "/_test/session/active-org/acme", nil, 200)
	for _, purpose := range []string{"create", "reconnect", "picker"} {
		ticket := purpose + ".fixture"
		page, h := send("GET", path+"?ticket="+ticket, nil, 200)
		require.Equal(t, "no-store", h.Get("Cache-Control"))
		require.Equal(t, "no-referrer", h.Get("Referrer-Policy"))
		for _, word := range []string{"whole files", "machine clients", "shared drives", "configured destinations", "same Google app", "Read-only", "fixture-v2", "privacy.test/notice", "Decline", "Continue to Google", "drive.file", "erasure"} {
			require.Contains(t, page, word)
		}
		require.NotContains(t, page, "/synthetic-provider")
		require.NotContains(t, page, "member@example.test")
		token := regexp.MustCompile(`name="_csrf"\s+value="([^"]+)"`).FindStringSubmatch(page)
		require.Len(t, token, 2)
		form := url.Values{"ticket": {ticket}, "decision": {"accept"}}
		send("POST", path, form, 403)
		form.Set("_csrf", token[1])
		form.Set("decision", "decline")
		declined, _ := send("POST", path, form, 200)
		require.Contains(t, declined, "You declined")
		form.Set("decision", "accept")
		if purpose == "picker" {
			approved, _ := send("POST", path, form, 200)
			require.Contains(t, approved, "data-picker-config")
		} else {
			_, h = send("POST", path, form, 303)
			require.Equal(t, "/synthetic-provider?state=synthetic", h.Get("Location"))
		}
	}
}
