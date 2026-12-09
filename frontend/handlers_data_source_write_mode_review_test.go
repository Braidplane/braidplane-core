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

func TestDataSourceWriteModeReviewBrowser(t *testing.T) {
	const preparePath = "/api/organizations/acme/data-sources/warehouse/restore-write-mode"
	const updatePath = "/api/organizations/acme/data-sources/warehouse"
	digest := "sha256:" + strings.Repeat("a", 64)
	stale := "sha256:" + strings.Repeat("b", 64)
	route := "/orgs/acme/data-sources/warehouse/restore-write-mode/review?review=" + url.QueryEscape(digest)
	var writes atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		assert.NotEmpty(t, req.Header.Get("Cookie"))
		switch req.Method {
		case http.MethodGet:
			assert.Equal(t, preparePath, req.URL.Path)
			writeJSON(w, `{"review_digest":"`+digest+`","review_url":"https://core.example.test`+route+`"}`)
		case http.MethodPatch:
			assert.Equal(t, updatePath, req.URL.Path)
			assert.NotEmpty(t, req.Header.Get("X-CSRF-Token"))
			var patch map[string]any
			assert.NoError(t, json.NewDecoder(req.Body).Decode(&patch))
			assert.Equal(t, map[string]any{"read_only": false, "write_mode_review_digest": digest}, patch)
			writes.Add(1)
			writeJSON(w, `{"read_only":false,"is_active":true}`)
		default:
			t.Error("unexpected backend method")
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
	seedResult, err := app.Test(seed)
	require.NoError(t, err)
	require.NoError(t, seedResult.Body.Close())
	require.Equal(t, http.StatusOK, seedResult.StatusCode)

	send := func(method, path, sessionCookie, csrf string, status int) string {
		t.Helper()
		form := url.Values{"_csrf": {csrf}, "ds_slug": {"unexpected-source"}}
		req := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(form.Encode()))
		req.Header.Set("Cookie", sessionCookie)
		if method == http.MethodPost {
			req.Header.Set("Content-Type", fiber.MIMEApplicationForm)
		}
		result, err := app.Test(req)
		require.NoError(t, err)
		defer func() { require.NoError(t, result.Body.Close()) }()
		body, err := io.ReadAll(result.Body)
		require.NoError(t, err)
		require.Equal(t, status, result.StatusCode, "%s", body)
		return string(body)
	}

	send(http.MethodGet, route, "", "", http.StatusSeeOther)
	send(http.MethodGet, strings.Replace(route, url.QueryEscape(digest), url.QueryEscape(stale), 1), cookie, "", http.StatusConflict)
	review := send(http.MethodGet, route, cookie, "", http.StatusOK)
	require.Contains(t, review, "<code>warehouse</code>")
	require.Contains(t, review, "Make source writable")
	csrf := regexp.MustCompile(`name="_csrf"\s+value="([^"]+)"`).FindStringSubmatch(review)
	require.Len(t, csrf, 2)
	send(http.MethodPost, route, cookie, "", http.StatusForbidden)
	require.Zero(t, writes.Load())
	require.Contains(t, send(http.MethodPost, route, cookie, csrf[1], http.StatusOK), "The source is writable.")
	require.EqualValues(t, 1, writes.Load())
}
