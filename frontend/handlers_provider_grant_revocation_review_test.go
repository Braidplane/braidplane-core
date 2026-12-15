package frontend

import (
	"html"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/gofiber/fiber/v3"
	"github.com/gofiber/fiber/v3/middleware/session"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestProviderGrantRevocationReviewBrowser(t *testing.T) {
	const route = "/orgs/acme/data-sources/warehouse/provider-grant/revoke/review"
	const backend = "/api/organizations/acme/data-sources/warehouse/provider-grant/revoke"
	const diagnostic = "synthetic-private-provider-diagnostic"
	etag := `"` + strings.Repeat("a", 64) + `"`
	var posts atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		assert.NotEmpty(t, req.Header.Get("Cookie"))
		assert.Equal(t, backend, req.URL.Path)
		assert.Empty(t, req.URL.RawQuery)
		w.Header().Set("Content-Type", "application/json")
		if req.Method == http.MethodGet {
			w.Header().Set("ETag", etag)
			_, _ = io.WriteString(w, `{"review_url":"https://core.example.test`+route+`"}`)
			return
		}
		assert.Equal(t, http.MethodPost, req.Method)
		assert.Equal(t, etag, req.Header.Get("If-Match"))
		assert.NotEmpty(t, req.Header.Get("X-CSRF-Token"))
		switch posts.Add(1) {
		case 1:
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, `{"error":{"code":"AUTH_FORBIDDEN","message":"Permission denied"}}`)
		case 2:
			w.WriteHeader(http.StatusPreconditionFailed)
			_, _ = io.WriteString(w, `{"error":{"code":"OAUTH_GRANT_CONFLICT","message":"Grant changed"}}`)
		case 3:
			w.WriteHeader(http.StatusUnprocessableEntity)
			_, _ = io.WriteString(w, `{"error":{"code":"PROVIDER_REVOKE_UNCONFIRMED","message":"`+diagnostic+`"}}`)
		case 4:
			w.WriteHeader(http.StatusUnprocessableEntity)
			_, _ = io.WriteString(w, `{"error":{"code":"GOOGLE_REVOKE_UNCONFIRMED","message":"`+diagnostic+`"}}`)
		case 5:
			_, _ = io.WriteString(w, `{"status":"revoked","oauth":{"revocation_outcome":"confirmed"}}`)
		default:
			_, _ = io.WriteString(w, `{"status":"revoked","oauth":{"failure_message":"`+diagnostic+`"}}`)
		}
	}))
	defer upstream.Close()
	store := session.NewStore()
	router, err := newHandlerTestRouter(upstream.URL, slog.New(slog.DiscardHandler), store)
	require.NoError(t, err)
	app := fiber.New()
	registerTestSessionRoute(app, store)
	router.RegisterRoutes(app, CommunityPresentation{})
	cookie := getAuthenticatedSessionCookie(t, app)
	seed := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/_test/session/active-org/acme", nil)
	seed.Header.Set("Cookie", cookie)
	result, err := app.Test(seed)
	require.NoError(t, err)
	require.NoError(t, result.Body.Close())
	require.Equal(t, http.StatusOK, result.StatusCode)

	send := func(method, sessionCookie, csrf, revision string, status int) string {
		t.Helper()
		form := url.Values{"_csrf": {csrf}, "grant_etag": {revision}, "ds_slug": {"unexpected-source"}}
		req := httptest.NewRequestWithContext(t.Context(), method, route, strings.NewReader(form.Encode()))
		req.Header.Set("Cookie", sessionCookie)
		if method == http.MethodPost {
			req.Header.Set("Content-Type", fiber.MIMEApplicationForm)
		}
		response, err := app.Test(req)
		require.NoError(t, err)
		defer func() { require.NoError(t, response.Body.Close()) }()
		body, err := io.ReadAll(response.Body)
		require.NoError(t, err)
		require.Equal(t, status, response.StatusCode, "%s", body)
		require.NotContains(t, string(body), diagnostic)
		if sessionCookie != "" && status != http.StatusForbidden {
			require.Equal(t, "no-store", response.Header.Get("Cache-Control"))
			require.Equal(t, "no-referrer", response.Header.Get("Referrer-Policy"))
		}
		return string(body)
	}

	send(http.MethodGet, "", "", "", http.StatusSeeOther)
	review := send(http.MethodGet, cookie, "", "", http.StatusOK)
	require.Contains(t, review, "<code>warehouse</code>")
	require.Contains(t, review, "same Google user and OAuth project")
	hidden := func(name string) string {
		t.Helper()
		values := regexp.MustCompile(`name="` + name + `"\s+value="([^"]+)"`).FindStringSubmatch(review)
		require.Len(t, values, 2)
		return html.UnescapeString(values[1])
	}
	csrf, revision := hidden("_csrf"), hidden("grant_etag")
	require.Equal(t, etag, revision)
	send(http.MethodPost, cookie, "", revision, http.StatusForbidden)
	send(http.MethodPost, cookie, csrf, "", http.StatusBadRequest)
	require.Zero(t, posts.Load())
	send(http.MethodPost, cookie, csrf, revision, http.StatusForbidden)
	require.Contains(t, send(http.MethodPost, cookie, csrf, revision, http.StatusPreconditionFailed), "The grant changed.")
	require.Contains(t, send(http.MethodPost, cookie, csrf, revision, http.StatusUnprocessableEntity), "Remove the app in HubSpot")
	require.Contains(t, send(http.MethodPost, cookie, csrf, revision, http.StatusUnprocessableEntity), "myaccount.google.com/connections")
	require.Contains(t, send(http.MethodPost, cookie, csrf, revision, http.StatusOK), "Google confirmed")
	require.Contains(t, send(http.MethodPost, cookie, csrf, revision, http.StatusOK), "Braidplane access through this provider grant was revoked.")
	require.EqualValues(t, 6, posts.Load())
}
