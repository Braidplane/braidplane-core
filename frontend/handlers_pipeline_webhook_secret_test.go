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

func TestPipelineWebhookSecretRotationBrowser(t *testing.T) {
	const route = "/orgs/acme/projects/ops/environments/prod/pipeline-triggers/incoming/webhook-secret/rotate"
	const tag = `"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"`
	const secret = "synthetic-webhook-key-returned-only-on-the-first-confirmation"
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		assert.Equal(t, "/api/organizations/acme/projects/ops/environments/prod/pipeline-triggers/incoming/webhook-secret/rotate", req.URL.Path)
		assert.NotEmpty(t, req.Header.Get("Cookie"))
		w.Header().Set("Content-Type", "application/json")
		if req.Method == http.MethodGet {
			w.Header().Set("ETag", tag)
			_, _ = io.WriteString(w, `{"pipeline_slug":"target","review_url":"https://core.example.test`+route+`"}`)
			return
		}
		assert.Equal(t, http.MethodPost, req.Method)
		assert.Equal(t, tag, req.Header.Get("If-Match"))
		assert.NotEmpty(t, req.Header.Get("X-CSRF-Token"))
		if calls.Add(1) == 1 {
			_, _ = io.WriteString(w, `{"key_version":2,"value":"`+secret+`"}`)
			return
		}
		w.WriteHeader(http.StatusPreconditionFailed)
		_, _ = io.WriteString(w, `{"code":"WEBHOOK_SECRET_ROTATION_CHANGED","message":"Review the current trigger"}`)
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

	send := func(method string, authenticated bool, csrf string, status int) string {
		t.Helper()
		form := url.Values{"rotation_etag": {tag}}
		if csrf != "" {
			form.Set("_csrf", csrf)
		}
		req := httptest.NewRequestWithContext(t.Context(), method, route, strings.NewReader(form.Encode()))
		if authenticated {
			req.Header.Set("Cookie", cookie)
		}
		if method == http.MethodPost {
			req.Header.Set("Content-Type", fiber.MIMEApplicationForm)
		}
		response, err := app.Test(req)
		require.NoError(t, err)
		defer func() { require.NoError(t, response.Body.Close()) }()
		body, err := io.ReadAll(response.Body)
		require.NoError(t, err)
		require.Equal(t, status, response.StatusCode, "%s", body)
		if authenticated && status != http.StatusForbidden {
			require.Equal(t, "no-store", response.Header.Get("Cache-Control"))
			require.Equal(t, "no-referrer", response.Header.Get("Referrer-Policy"))
			require.Contains(t, response.Header.Get("Content-Security-Policy"), "form-action 'self'")
		}
		return string(body)
	}

	send(http.MethodGet, false, "", http.StatusSeeOther)
	review := send(http.MethodGet, true, "", http.StatusOK)
	require.Contains(t, review, "acme / ops / prod / incoming")
	require.Contains(t, review, "<strong>target</strong>")
	require.Contains(t, review, `name="rotation_etag"`)
	require.NotContains(t, review, secret)
	csrf := regexp.MustCompile(`name="_csrf" value="([^"]+)"`).FindStringSubmatch(review)
	require.Len(t, csrf, 2)
	send(http.MethodPost, true, "", http.StatusForbidden)
	require.Zero(t, calls.Load())
	require.Contains(t, send(http.MethodPost, true, csrf[1], http.StatusOK), secret)
	replay := send(http.MethodPost, true, csrf[1], http.StatusPreconditionFailed)
	require.Contains(t, replay, "Review current trigger")
	require.NotContains(t, replay, secret)
	require.NotContains(t, send(http.MethodGet, true, "", http.StatusOK), secret)
}
