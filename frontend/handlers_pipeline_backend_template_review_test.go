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

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
)

func TestPipelineBackendTemplateReviewBrowserChecksSessionAndCSRF(t *testing.T) {
	const browserPath = "/orgs/acme/projects/forecast/pipeline-backend/template-review"
	const backend = "/api/organizations/acme/projects/forecast/pipeline-backend"
	digest := "sha256:" + strings.Repeat("a", 64)
	href := browserPath + "?" + (url.Values{
		"review": {digest}, "data_source_slug": {"github-connection"}, "provider_owner": {"acme"},
		"repository_name": {"forecast-pipelines"}, "tracked_branch": {"main"}, "pipeline_dir": {"pipelines"},
	}).Encode()
	var stale atomic.Bool
	var applied atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		assert.NotEmpty(t, req.Header.Get("Cookie"))
		switch req.URL.Path {
		case backend + "/template-review":
			assert.Equal(t, http.MethodPost, req.Method)
			var body api.ProjectPipelineBackendTemplateReviewRequest
			if assert.NoError(t, json.NewDecoder(req.Body).Decode(&body)) {
				assert.Equal(t, "github-connection", body.DataSourceSlug)
				assert.Equal(t, "forecast-pipelines", body.RepositoryName)
			}
			review := digest
			if stale.Load() {
				review = "sha256:" + strings.Repeat("b", 64)
			}
			writeJSON(w, `{"review_url":"https://core.example.test/review","review_digest":"`+review+`","replaces_backend":true}`)
		case backend:
			applied.Add(1)
			assert.Equal(t, http.MethodPut, req.Method)
			assert.NotEmpty(t, req.Header.Get("X-CSRF-Token"))
			var body api.SetProjectPipelineBackendRequest
			if assert.NoError(t, json.NewDecoder(req.Body).Decode(&body)) {
				assert.Equal(t, api.SetProjectPipelineBackendRequestModeCreateFromTemplate, body.Mode)
				assert.Equal(t, "github-connection", body.DataSourceSlug)
				assert.Equal(t, new(digest), body.TemplateReviewDigest)
				assert.Equal(t, new("forecast-pipelines"), body.RepositoryName)
			}
			writeJSON(w, `{"slug":"forecast","name":"Forecast"}`)
		default:
			assert.Fail(t, "unexpected backend request", req.URL.Path)
			w.WriteHeader(http.StatusInternalServerError)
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

	send := func(method, sessionCookie, csrf string, status int) string {
		t.Helper()
		form := url.Values{"_csrf": {csrf}, "repository_name": {"unreviewed"}}
		req := httptest.NewRequestWithContext(t.Context(), method, href, strings.NewReader(form.Encode()))
		req.Header.Set("Cookie", sessionCookie)
		if method == http.MethodPost {
			req.Header.Set("Content-Type", fiber.MIMEApplicationForm)
		}
		resp, err := app.Test(req)
		require.NoError(t, err)
		defer func() { require.NoError(t, resp.Body.Close()) }()
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.Equal(t, status, resp.StatusCode, "%s", body)
		return string(body)
	}

	send(http.MethodGet, "", "", http.StatusSeeOther)
	review := send(http.MethodGet, cookie, "", http.StatusOK)
	require.Contains(t, review, "<code>acme/forecast-pipelines</code>")
	require.Contains(t, review, "Core will remove pipelines absent")
	csrf := regexp.MustCompile(`name="_csrf"\s+value="([^"]+)"`).FindStringSubmatch(review)
	require.Len(t, csrf, 2)
	stale.Store(true)
	require.NotContains(t, send(http.MethodGet, cookie, "", http.StatusConflict), "Create and connect repository")
	send(http.MethodPost, cookie, "", http.StatusForbidden)
	require.Zero(t, applied.Load())
	require.Contains(t, send(http.MethodPost, cookie, csrf[1], http.StatusOK), "The private repository is connected")
	require.EqualValues(t, 1, applied.Load())
}
