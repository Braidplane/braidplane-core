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

func TestDataSourceSetupForCreateOnlyBrowser(t *testing.T) {
	const route = "/orgs/acme/data-sources"
	const apiRoute = "/api/organizations/acme/data-sources"
	const password = "synthetic-connection-value"
	var draftTests, creates atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == http.MethodGet && req.URL.Path == "/api/organizations/acme/authorization/permissions":
			writeJSON(w, `{"permissions":[{"resource":"datasources","action":"create"}]}`)
		case req.Method == http.MethodGet && req.URL.Path == "/api/organizations/acme/data-source-setup":
			writeJSON(w, `{"setup_url":"https://core.example.test/orgs/acme/data-sources?create=true#create-data-source","connectors":[{"id":"postgres","name":"PostgreSQL","availability":{"code":"available"},"methods":[{"id":"credentials","name":"Use credentials","availability":{"code":"available"}}]},{"id":"http","name":"HTTP","availability":{"code":"available"},"methods":[{"id":"credentials","name":"Use credentials","availability":{"code":"available"}},{"id":"oauth","name":"OAuth","availability":{"code":"available"}}]}]}`)
		case req.Method == http.MethodGet && (req.URL.Path == apiRoute || req.URL.Path == "/api/organizations/acme/connector-descriptors"):
			w.WriteHeader(http.StatusForbidden)
		case req.Method == http.MethodPost && req.URL.Path == apiRoute+"/test-connection":
			assert.NotEmpty(t, req.Header.Get("X-CSRF-Token"))
			body, err := io.ReadAll(req.Body)
			assert.NoError(t, err)
			assert.Contains(t, string(body), password)
			draftTests.Add(1)
			w.WriteHeader(http.StatusNoContent)
		case req.Method == http.MethodPost && req.URL.Path == apiRoute:
			assert.NotEmpty(t, req.Header.Get("X-CSRF-Token"))
			body, err := io.ReadAll(req.Body)
			assert.NoError(t, err)
			assert.Contains(t, string(body), password)
			creates.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_, _ = io.WriteString(w, `{"slug":"fixture-db","name":"Fixture DB","type":"postgres","config":{"host":"db.example.test","port":5432,"database":"app"},"is_active":true}`)
		default:
			w.WriteHeader(http.StatusNotFound)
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

	send := func(method, path, csrf, authMode string, status int) (string, string) {
		t.Helper()
		form := url.Values{
			"setup_only": {"true"}, "type": {"postgres"}, "name": {"Fixture DB"},
			"host": {"db.example.test"}, "port": {"5432"}, "database": {"app"},
			"username": {"fixture"}, "password": {password}, "_csrf": {csrf},
		}
		if authMode != "" {
			form.Set("type", "http")
			form.Set("http_auth_type", authMode)
		}
		req := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(form.Encode()))
		req.Header.Set("Cookie", cookie)
		if method == http.MethodPost {
			req.Header.Set("Content-Type", fiber.MIMEApplicationForm)
		}
		response, err := app.Test(req)
		require.NoError(t, err)
		defer func() { require.NoError(t, response.Body.Close()) }()
		body, err := io.ReadAll(response.Body)
		require.NoError(t, err)
		require.Equal(t, status, response.StatusCode, "%s", body)
		require.NotContains(t, string(body), password)
		return string(body), response.Header.Get("Location")
	}

	form, _ := send(http.MethodGet, route+"?create=true", "", "", http.StatusOK)
	_, typeControl, _ := strings.Cut(form, `id="data-source-type"`)
	options, _, _ := strings.Cut(typeControl, "</select>")
	require.Contains(t, options, `<option value="postgres">Postgres</option>`)
	require.Contains(t, form, `data-ds-choice="postgres"`)
	require.NotContains(t, form, `data-ds-choice="mysql"`)
	require.Contains(t, form, `name="setup_only"`)
	require.NotContains(t, form, "No data sources found")
	require.Contains(t, form, `value="static"`)
	require.NotContains(t, form, `value="authorization_code"`)
	require.NotContains(t, form, `value="client_credentials"`)
	_, formContent, _ := strings.Cut(form, `id="create-data-source"`)
	csrf := regexp.MustCompile(`name="_csrf"\s+value="([^"]+)"`).FindStringSubmatch(formContent)
	require.Len(t, csrf, 2)
	for _, mode := range []string{"authorization_code", "client_credentials"} {
		rejected, _ := send(http.MethodPost, route, csrf[1], mode, http.StatusBadRequest)
		require.Contains(t, rejected, "HTTP OAuth requires access to the saved data source settings")
		require.Zero(t, creates.Load())
	}
	send(http.MethodPost, route+"/test-connection", "", "", http.StatusForbidden)
	require.Zero(t, draftTests.Load())
	tested, _ := send(http.MethodPost, route+"/test-connection", csrf[1], "", http.StatusOK)
	require.Contains(t, tested, "Connection successful.")
	require.Contains(t, tested, "Set up Postgres")
	require.EqualValues(t, 1, draftTests.Load())
	require.Zero(t, creates.Load())
	_, location := send(http.MethodPost, route, csrf[1], "", http.StatusSeeOther)
	require.EqualValues(t, 1, creates.Load())
	confirmed, _ := send(http.MethodGet, location, "", "", http.StatusOK)
	require.Contains(t, confirmed, "Data source created.")
}
