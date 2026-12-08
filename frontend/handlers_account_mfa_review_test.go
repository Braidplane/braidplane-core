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
	"sync/atomic"
	"testing"

	"github.com/gofiber/fiber/v3"
	"github.com/gofiber/fiber/v3/middleware/session"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAccountEmailMFAReviewUsesMatchingBrowserSession(t *testing.T) {
	t.Parallel()
	const route = "/account/security/mfa/review/test-user/disable"
	var authenticatedRecently atomic.Bool
	var updates atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.URL.Path != "/api/users/profile" {
			http.NotFound(w, req)
			return
		}
		assert.NotEmpty(t, req.Header.Get("Cookie"))
		if req.Method == http.MethodGet {
			writeJSON(w, accountUserJSON(true))
			return
		}
		assert.Equal(t, http.MethodPatch, req.Method)
		assert.NotEmpty(t, req.Header.Get("X-CSRF-Token"))
		var input map[string]any
		if !assert.NoError(t, json.NewDecoder(req.Body).Decode(&input)) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		assert.Equal(t, map[string]any{"mfa_email_enabled": false}, input)
		updates.Add(1)
		if !authenticatedRecently.Load() {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, `{"error":{"code":"RECENT_AUTHENTICATION_REQUIRED","message":"Sign in again with your password or MFA before changing MFA settings."}}`)
			return
		}
		writeJSON(w, accountUserJSON(false))
	}))
	defer upstream.Close()
	store := session.NewStore()
	router, err := newHandlerTestRouter(upstream.URL, slog.New(slog.DiscardHandler), store)
	require.NoError(t, err)
	app := fiber.New()
	registerTestSessionRoute(app, store)
	router.RegisterRoutes(app, CommunityPresentation{})
	cookie := getAuthenticatedSessionCookie(t, app)

	send := func(method, path, auth, csrf string, want int) string {
		t.Helper()
		form := url.Values{}
		if csrf != "" {
			form.Set("_csrf", csrf)
		}
		req := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(form.Encode()))
		req.Header.Set("Cookie", auth)
		if method == http.MethodPost {
			req.Header.Set("Content-Type", fiber.MIMEApplicationForm)
		}
		response, err := app.Test(req)
		require.NoError(t, err)
		defer func() { require.NoError(t, response.Body.Close()) }()
		body, err := io.ReadAll(response.Body)
		require.NoError(t, err)
		require.Equal(t, want, response.StatusCode, "%s", body)
		return string(body)
	}

	send(http.MethodGet, route, "", "", http.StatusSeeOther)
	review := send(http.MethodGet, route, cookie, "", http.StatusOK)
	require.Contains(t, review, "Disable email MFA")
	require.Contains(t, review, "test@example.com")
	csrf := regexp.MustCompile(`name="_csrf" value="([^"]+)"`).FindStringSubmatch(review)
	require.Len(t, csrf, 2)
	foreign := strings.Replace(route, "test-user", "someone-else", 1)
	send(http.MethodGet, foreign, cookie, "", http.StatusNotFound)
	send(http.MethodPost, foreign, cookie, csrf[1], http.StatusNotFound)
	send(http.MethodPost, route, cookie, "", http.StatusForbidden)
	require.Zero(t, updates.Load())
	expired := send(http.MethodPost, route, cookie, csrf[1], http.StatusForbidden)
	require.Contains(t, expired, "Sign in again with your password or MFA before changing MFA settings.")
	require.Contains(t, expired, loginRedirectPath(route))
	require.NotContains(t, expired, `action="`+route+`"`)
	authenticatedRecently.Store(true)
	require.Contains(t, send(http.MethodPost, route, cookie, csrf[1], http.StatusOK), "Email MFA settings saved.")
	require.EqualValues(t, 2, updates.Load())
}
