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

func TestEnvironmentSecretReviewBrowser(t *testing.T) {
	const route = "/orgs/acme/environments/prod/secrets/API_TOKEN/review"
	const backend = "/api/organizations/acme/environments/prod/secrets/API_TOKEN"
	const secret = "synthetic-plaintext-for-browser-test"
	var writes atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		assert.NotEmpty(t, req.Header.Get("Cookie"))
		switch req.Method {
		case http.MethodGet:
			assert.Equal(t, backend+"/review", req.URL.Path)
			writeJSON(w, `{"review_url":"https://core.example.test`+route+`","protected":true}`)
		case http.MethodPut:
			assert.Equal(t, backend, req.URL.Path)
			assert.NotEmpty(t, req.Header.Get("X-CSRF-Token"))
			var body map[string]any
			assert.NoError(t, json.NewDecoder(req.Body).Decode(&body))
			assert.Equal(t, secret, body["value"])
			assert.NotContains(t, body, "key")
			writes.Add(1)
			if body["protected_environment_confirmation"] != "prod" {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, `{"error":{"code":"VALIDATION_FAILED","message":"`+secret+`"}}`)
				return
			}
			writeJSON(w, `{"key":"API_TOKEN","configured":true}`)
		default:
			t.Errorf("unexpected backend method %s", req.Method)
			w.WriteHeader(http.StatusMethodNotAllowed)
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
	seeded, err := app.Test(seed)
	require.NoError(t, err)
	require.NoError(t, seeded.Body.Close())
	require.Equal(t, http.StatusOK, seeded.StatusCode)

	send := func(method, sessionCookie, csrf, confirmation string, status int) string {
		t.Helper()
		form := url.Values{
			"_csrf": {csrf}, "key": {"OTHER_KEY"}, "value": {secret}, "protected_environment_confirmation": {confirmation},
		}
		req := httptest.NewRequestWithContext(t.Context(), method, route, strings.NewReader(form.Encode()))
		req.Header.Set("Cookie", sessionCookie)
		if method == http.MethodPost {
			req.Header.Set("Content-Type", fiber.MIMEApplicationForm)
		}
		res, err := app.Test(req)
		require.NoError(t, err)
		defer func() { require.NoError(t, res.Body.Close()) }()
		body, err := io.ReadAll(res.Body)
		require.NoError(t, err)
		require.Equal(t, status, res.StatusCode, "%s", body)
		require.NotContains(t, string(body), secret)
		if sessionCookie != "" && status != http.StatusForbidden {
			require.Equal(t, "no-store", res.Header.Get("Cache-Control"))
			require.Equal(t, "no-referrer", res.Header.Get("Referrer-Policy"))
		}
		return string(body)
	}

	send(http.MethodGet, "", "", "", http.StatusSeeOther)
	review := send(http.MethodGet, cookie, "", "", http.StatusOK)
	require.Contains(t, review, "<code>API_TOKEN</code>")
	require.Contains(t, review, `name="protected_environment_confirmation"`)
	csrf := regexp.MustCompile(`name="_csrf"\s+value="([^"]+)"`).FindStringSubmatch(review)
	require.Len(t, csrf, 2)
	send(http.MethodPost, cookie, "", "prod", http.StatusForbidden)
	require.Zero(t, writes.Load())
	require.Contains(t, send(http.MethodPost, cookie, csrf[1], "", http.StatusBadRequest), "The secret could not be saved.")
	require.Contains(t, send(http.MethodPost, cookie, csrf[1], "prod", http.StatusOK), "Secret saved.")
	require.EqualValues(t, 2, writes.Load())
}
