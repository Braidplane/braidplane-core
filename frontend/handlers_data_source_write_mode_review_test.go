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
	"github.com/Braidplane/braidplane-core/frontend/views"
)

func TestBigQueryWriteReviewRequestsConsentWithoutUpdatingSource(t *testing.T) {
	const base = "/orgs/acme/data-sources/warehouse/restore-write-mode/review"
	const redirect = "https://accounts.google.com/o/oauth2/v2/auth?state=synthetic-state"
	digest := "sha256:" + strings.Repeat("a", 64)
	reviewed := base + "?review=" + url.QueryEscape(digest)
	var starts atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		assert.NotEmpty(t, req.Header.Get("Cookie"))
		w.Header().Set("Content-Type", "application/json")
		switch req.Method {
		case http.MethodGet:
			assert.Equal(t, "/api/organizations/acme/data-sources/warehouse/restore-write-mode", req.URL.Path)
			writeJSON(w, `{"review_digest":"`+digest+`","review_url":"https://core.example.test`+reviewed+`","requires_google_consent":true}`)
		case http.MethodPost:
			assert.Equal(t, "/api/organizations/acme/provider-connectors/bigquery/installs", req.URL.Path)
			assert.NotEmpty(t, req.Header.Get("X-CSRF-Token"))
			var body map[string]any
			assert.NoError(t, json.NewDecoder(req.Body).Decode(&body))
			assert.Equal(t, map[string]any{"intent": "enable_bigquery_writes", "data_source_slug": "warehouse", "write_mode_review_digest": digest, "more_time": true}, body)
			if starts.Add(1) == 1 {
				w.WriteHeader(http.StatusConflict)
				_, _ = io.WriteString(w, `{"message":"source changed"}`)
				return
			}
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, `{"provider":"bigquery","authorization_url":"`+redirect+`","intent":"enable_bigquery_writes"}`)
		default:
			t.Errorf("unexpected request during consent: %s %s", req.Method, req.URL.Path)
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	defer upstream.Close()
	store := session.NewStore()
	router, err := newHandlerTestRouter(upstream.URL, slog.New(slog.DiscardHandler), store)
	require.NoError(t, err)
	app := fiber.New()
	registerTestSessionRoute(app, store)
	router.SetDocumentationURL("https://docs.example.test/")
	router.RegisterRoutes(app, privacyTestPresentation{})
	cookie := getAuthenticatedSessionCookie(t, app)
	setActiveOrganizationSlugInSession(t, app, cookie, "acme")
	send := func(method, path, csrf string, status int) string {
		t.Helper()
		form := url.Values{"_csrf": {csrf}, "intent": {"enable_bigquery_writes"}, "more_time": {"true"}, "data_source_slug": {"other"}}
		req := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(form.Encode()))
		req.Header.Set("Cookie", cookie)
		if method == http.MethodPost {
			req.Header.Set("Content-Type", fiber.MIMEApplicationForm)
		}
		res, err := app.Test(req)
		require.NoError(t, err)
		defer func() { _ = res.Body.Close() }()
		body, err := io.ReadAll(res.Body)
		require.NoError(t, err)
		require.Equal(t, status, res.StatusCode, "%s", body)
		if status == http.StatusSeeOther {
			require.Equal(t, redirect, res.Header.Get("Location"))
		}
		return string(body)
	}
	fromSettings := views.BigQueryWriteReviewHref("acme", "warehouse")
	markup := send(http.MethodGet, fromSettings, "", http.StatusOK)
	for _, html := range []string{markup, send(http.MethodGet, reviewed, "", http.StatusOK)} {
		require.Contains(t, html, `action="`+reviewed+`"`)
		require.Contains(t, html, `name="intent" value="enable_bigquery_writes"`)
		require.Contains(t, html, "full BigQuery access")
		require.Contains(t, html, "same Google account")
		require.Contains(t, html, "current grant stays in place")
		require.Contains(t, html, "Keep read-only")
		before, _, hasConsent := strings.Cut(html, "Enable writes with Google")
		require.True(t, hasConsent)
		require.Contains(t, before, `href="https://docs.example.test/legal/google/"`)
		require.Contains(t, before, "seven days after consent")
		require.NotContains(t, html, "Make source writable")
	}
	csrf := regexp.MustCompile(`name="_csrf"\s+value="([^"]+)"`).FindStringSubmatch(markup)
	require.Len(t, csrf, 2)
	stale := send(http.MethodGet, base+"?review="+url.QueryEscape("sha256:"+strings.Repeat("b", 64)), "", http.StatusConflict)
	require.NotContains(t, stale, "Enable writes with Google")
	require.NotContains(t, stale, "Google data privacy notice")
	send(http.MethodPost, fromSettings, csrf[1], http.StatusBadRequest)
	send(http.MethodPost, reviewed, "", http.StatusForbidden)
	require.Zero(t, starts.Load())
	require.Contains(t, send(http.MethodPost, reviewed, csrf[1], http.StatusConflict), "source changed")
	send(http.MethodPost, reviewed, csrf[1], http.StatusSeeOther)
	require.EqualValues(t, 2, starts.Load())
}

func TestBigQueryWriteCallbackFeedbackChecksPersistedAccess(t *testing.T) {
	ds := &api.DataSource{Type: api.DataSourceTypeBigquery, IsActive: true, ReadOnly: true, Credential: &api.CredentialMetadata{
		Kind: api.Oauth2Grant, Status: api.CredentialStatusActive,
		Oauth: &api.CredentialOAuthMetadata{Provider: "bigquery", Scopes: []string{"openid", "email", "https://www.googleapis.com/auth/bigquery.readonly"}},
	}}
	for _, status := range []string{"denied", "expired", "error"} {
		require.Contains(t, validatedDataSourceOAuthFeedback("bigquery_writes_"+status, ds).Message, "still read-only")
	}
	require.Empty(t, validatedDataSourceOAuthFeedback("bigquery_writes_success", ds).Message)
	ds.ReadOnly = false
	require.Empty(t, validatedDataSourceOAuthFeedback("bigquery_writes_success", ds).Message)
	ds.Credential.Oauth.Scopes[2] = "https://www.googleapis.com/auth/bigquery"
	require.Equal(t, "success", validatedDataSourceOAuthFeedback("bigquery_writes_success", ds).Kind)
	require.Empty(t, validatedDataSourceOAuthFeedback("bigquery_writes_denied", ds).Message)
	ds.IsActive = false
	require.Empty(t, validatedDataSourceOAuthFeedback("bigquery_writes_success", ds).Message)
}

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
	router.SetDocumentationURL("https://docs.example.test/")
	router.RegisterRoutes(app, privacyTestPresentation{})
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
	require.NotContains(t, review, "Google data privacy notice")
	csrf := regexp.MustCompile(`name="_csrf"\s+value="([^"]+)"`).FindStringSubmatch(review)
	require.Len(t, csrf, 2)
	send(http.MethodPost, route, cookie, "", http.StatusForbidden)
	require.Zero(t, writes.Load())
	require.Contains(t, send(http.MethodPost, route, cookie, csrf[1], http.StatusOK), "The source is writable.")
	require.EqualValues(t, 1, writes.Load())
}
