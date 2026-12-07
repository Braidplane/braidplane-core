package frontend

import (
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

func TestStoredConnectionTestReviewBrowser(t *testing.T) {
	const route = "/orgs/acme/data-sources/warehouse/test-connection/review"
	const backend = "/api/organizations/acme/data-sources/warehouse/test-connection"
	const providerDetail = "synthetic-private-provider-diagnostic"
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		assert.NotEmpty(t, req.Header.Get("Cookie"))
		assert.Equal(t, backend, req.URL.Path)
		if req.Method == http.MethodGet {
			writeJSON(w, `{"review_url":"https://core.example.test`+route+`"}`)
			return
		}
		assert.Equal(t, http.MethodPost, req.Method)
		assert.NotEmpty(t, req.Header.Get("X-CSRF-Token"))
		if calls.Add(1) == 1 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnprocessableEntity)
			_, _ = io.WriteString(w, `{"error":{"code":"CONNECTION_FAILED","message":"`+providerDetail+`"}}`)
			return
		}
		w.WriteHeader(http.StatusNoContent)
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

	send := func(method, sessionCookie, csrf string, status int) string {
		t.Helper()
		form := url.Values{"_csrf": {csrf}, "ds_slug": {"unexpected-source"}}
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
		require.NotContains(t, string(body), providerDetail)
		if sessionCookie != "" && status != http.StatusForbidden {
			require.Equal(t, "no-store", response.Header.Get("Cache-Control"))
			require.Equal(t, "no-referrer", response.Header.Get("Referrer-Policy"))
		}
		return string(body)
	}

	send(http.MethodGet, "", "", http.StatusSeeOther)
	review := send(http.MethodGet, cookie, "", http.StatusOK)
	require.Contains(t, review, "<code>warehouse</code>")
	csrf := regexp.MustCompile(`name="_csrf"\s+value="([^"]+)"`).FindStringSubmatch(review)
	require.Len(t, csrf, 2)
	send(http.MethodPost, cookie, "", http.StatusForbidden)
	require.Zero(t, calls.Load())
	failed := send(http.MethodPost, cookie, csrf[1], http.StatusUnprocessableEntity)
	require.Contains(t, failed, "Connection test failed.")
	require.Contains(t, send(http.MethodPost, cookie, csrf[1], http.StatusOK), "Connection test passed.")
	require.EqualValues(t, 2, calls.Load())
}
