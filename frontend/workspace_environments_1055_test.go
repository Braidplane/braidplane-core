package frontend

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/gofiber/fiber/v3"
	"github.com/stretchr/testify/require"
)

const (
	org1055     = "/organizations/acme-hq"
	catalog1055 = org1055 + "/environments"
	prod1055    = catalog1055 + "/prod"
	project1055 = "/orgs/acme-hq/projects/default/environments"
	source1055  = "/orgs/acme-hq/data-sources/sheet"
)

type reply1055 struct {
	status int
	body   string
}

// Keys include the backend verb, path without the API mount prefix, and optional sorted query.
func request1055(t *testing.T, path, form string, replies map[string]reply1055, want int, fragments ...string) http.Header {
	t.Helper()
	var used sync.Map
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		key := r.Method + " " + strings.TrimPrefix(r.URL.Path, "/api")
		if _, ok := replies[key+"?"+r.URL.Query().Encode()]; ok {
			key += "?" + r.URL.Query().Encode()
		}
		if reply, ok := replies[key]; ok {
			used.Store(key, true)
			w.WriteHeader(reply.status)
			writeJSON(w, reply.body)
			return
		}
		if handleTestAdminRolePermissions(w, r) {
			return
		}
		if r.Method != http.MethodGet {
			t.Errorf("unexpected mutation %s", key)
		}
		writeProjectBindingReloadFixture(w, r)
	}))
	defer server.Close()
	app, cookie := setupBindingActionTestApp(t, server.URL)
	method := http.MethodGet
	if form != "" {
		method = http.MethodPost
	}
	req := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(form))
	req.Header.Set("Cookie", cookie)
	if form != "" {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		addCSRFToken(t, app, req)
	}
	resp, err := app.Test(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, want, resp.StatusCode, "%s %s location %s", method, path, resp.Header.Get("Location"))
	for _, fragment := range fragments {
		require.Contains(t, string(body), fragment, path)
	}
	require.NotContains(t, string(body), "synthetic-write-only")
	for key := range replies {
		_, ok := used.Load(key)
		require.Truef(t, ok, "unused fixture %s for %s", key, path)
	}
	return resp.Header
}

func TestEnvironmentValidation1055(t *testing.T) {
	for _, tc := range []struct{ path, form, message string }{
		{catalog1055, "name=+", "Environment name is required."},
		{catalog1055, "name=Preview&color=invalid", "Environment color is invalid."},
		{catalog1055, "name=Preview&color=amber&slug=bad_slug", "Environment slug is invalid."},
		{prod1055 + "/update", "name=+", "Environment name is required."},
		{prod1055 + "/update", "name=Preview&color=invalid", "Environment color is invalid."},
		{prod1055 + "/delete", "confirm_slug=dev", "Environment deletion was not confirmed."},
		{prod1055 + "/runtime-variables", "key=+", "Runtime variable key is required."},
		{prod1055 + "/runtime-variables", "key=size&value_type=bad", "Runtime variable type is invalid."},
		{prod1055 + "/runtime-variables", "key=size&value_type=text", "Runtime variable value is required."},
		{prod1055 + "/secrets", "key=+&value=synthetic-write-only", "Environment secret key is required."},
		{prod1055 + "/secrets", "key=TOKEN", "Environment secret value is required."},
		{project1055 + "/enable", "environment_slug=bad_slug", "Environment slug is invalid."},
	} {
		t.Run(tc.message, func(t *testing.T) {
			request1055(t, tc.path, tc.form, nil, 400, tc.message)
			if strings.HasPrefix(tc.path, prod1055+"/") {
				request1055(t, tc.path, tc.form+"&return_to=full", nil, 400, tc.message, "Production")
			}
		})
	}
}

func TestEnvironmentMutationRecovery1055(t *testing.T) {
	const projectAPI = org1055 + "/projects/default/environments/prod"
	for _, tc := range []struct{ path, form, backend, message string }{
		{catalog1055, "name=Preview&color=amber&protected=on", "POST " + catalog1055, "creating the environment"},
		{prod1055 + "/update", "name=Preview&color=amber", "PUT " + prod1055, "updating the environment"},
		{prod1055 + "/delete", "confirm_slug=prod", "DELETE " + prod1055, "deleting the environment"},
		{prod1055 + "/runtime-variables", "key=size&value_type=text&value=large", "PUT " + prod1055 + "/runtime-variables/size", "Runtime variable could not be saved."},
		{prod1055 + "/runtime-variables/size/delete", "protected_environment_confirmation=prod", "DELETE " + prod1055 + "/runtime-variables/size", "Runtime variable could not be deleted."},
		{prod1055 + "/secrets", "key=TOKEN&value=synthetic-write-only", "PUT " + prod1055 + "/secrets/TOKEN", "Environment secret could not be saved."},
		{prod1055 + "/secrets/TOKEN/delete", "protected_environment_confirmation=prod", "DELETE " + prod1055 + "/secrets/TOKEN", "Environment secret could not be deleted."},
		{project1055 + "/enable", "environment_slug=prod", "PUT " + projectAPI, "enabling the project environment"},
		{project1055 + "/prod/default", "protected_environment_confirmation=prod", "PUT " + projectAPI, "setting the default environment"},
		{project1055 + "/prod/disable", "protected_environment_confirmation=prod", "DELETE " + projectAPI, "disabling the project environment"},
	} {
		t.Run(tc.path, func(t *testing.T) {
			failures := map[string]reply1055{tc.backend: {409, "{}"}}
			request1055(t, tc.path, tc.form, failures, 409, tc.message)
			if tc.path == prod1055+"/update" || tc.path == prod1055+"/delete" {
				request1055(t, tc.path, tc.form+"&return_to=full", failures, 409, tc.message, "Production")
			}
			malformedStatus := 400
			if tc.path == catalog1055 {
				malformedStatus = 409
			}
			request1055(t, tc.path, tc.form, map[string]reply1055{tc.backend: {malformedStatus, "{"}}, 500, tc.message)
			headers := request1055(t, tc.path, tc.form, map[string]reply1055{tc.backend: {401, "{}"}}, 303)
			require.Equal(t, loginRedirectPath(tc.path), headers.Get("Location"))
		})
	}
}

func TestEnvironmentDetailScope1055(t *testing.T) {
	request1055(t, catalog1055+"/gone", "", nil, 404, "Environment was not found.")
	for _, tc := range []struct{ section, resource, message string }{
		{"variables", "runtime-variables", "loading runtime variables"},
		{"secrets", "secrets", "loading environment secrets"},
	} {
		path := prod1055 + "?section=" + tc.section
		key := "GET " + prod1055 + "/" + tc.resource
		request1055(t, path, "", map[string]reply1055{key: {503, "{}"}}, 503, tc.message, "Production")
		h := request1055(t, path, "", map[string]reply1055{key: {401, "{}"}}, 303)
		require.Equal(t, loginRedirectPath(path), h.Get("Location"))
	}
	h := request1055(t, prod1055+"/update?section=variables&list_return=%2Fcatalog&extra=omit", "return_to=full&name=Production&color=amber", map[string]reply1055{"PUT " + prod1055: {200, "{}"}}, 303)
	require.Equal(t, prod1055+"?list_return=%2Fcatalog&section=variables", h.Get("Location"))
}

func TestVariableComparisonRecovery1055(t *testing.T) {
	const page = org1055 + "/runtime-variables"
	const comparison = "GET " + org1055 + "/runtime-variable-comparison"
	const edit = page + "?define=1&key=size"
	const definition = org1055 + "/runtime-variable-definitions/size"
	const rows = `{"environments":[],"rows":[{"key":"size","definition":{"key":"size","description":"Saved size","value_type":"text"},"cells":[]}]}`
	for _, query := range []string{"?pipeline=orders", "?project=default", "?project=default&pipeline=orders"} {
		request1055(t, page+query, "", nil, 400)
	}
	request1055(t, page, "key=+", nil, 400)
	request1055(t, page, "action=delete&key=size", nil, 400)
	request1055(t, edit, "", map[string]reply1055{comparison: {200, rows}}, 200, "Edit size", "Saved size", "Confirm protected environments")
	request1055(t, edit, "", map[string]reply1055{comparison: {200, "{}"}}, 404, "definition could not be found")
	request1055(t, edit, "", map[string]reply1055{comparison: {200, rows}, "GET " + catalog1055: {503, "{}"}}, 503, "Environment protection could not be loaded")
	for _, reply := range []reply1055{{502, "{}"}, {200, "{"}} {
		request1055(t, page, "", map[string]reply1055{comparison: reply}, 502, "Runtime variables could not be loaded.")
	}
	request1055(t, edit, "description=New+size&value_type=text", map[string]reply1055{"PUT " + definition: {409, "{}"}, comparison: {503, "{}"}}, 409, "definition could not be saved", "New size", "data-dirty-unsaved")
	request1055(t, page+"?key=size", "action=delete", map[string]reply1055{"DELETE " + definition: {409, "{}"}, comparison: {200, rows}}, 409, "definition could not be saved", "Saved size")
	h := request1055(t, edit, "action=delete", map[string]reply1055{"DELETE " + definition: {204, ""}}, 303)
	require.Equal(t, page, h.Get("Location"))
	version := page + "?project=default&pipeline=orders&spec_hash=" + bindingSetupHash
	key := "GET " + org1055 + "/projects/default/pipelines/orders/versions/" + bindingSetupHash
	request1055(t, version, "", map[string]reply1055{key: {404, "{}"}}, 404, "selected pipeline version could not be loaded")
	for _, tc := range []struct{ path, form, key string }{{version, "", key}, {page, "", comparison}, {edit, "action=delete", "DELETE " + definition}} {
		h := request1055(t, tc.path, tc.form, map[string]reply1055{tc.key: {401, "{}"}}, 303)
		require.Equal(t, loginRedirectPath(tc.path), h.Get("Location"))
	}
}

func TestEnvironmentReadFailures1055(t *testing.T) {
	const project = org1055 + "/projects/default"
	for _, tc := range []struct{ path, key, message string }{
		{catalog1055, catalog1055, organizationEnvironmentsLoadErrorMessage},
		{prod1055, catalog1055, organizationEnvironmentsLoadErrorMessage},
		{project1055, catalog1055, organizationEnvironmentsLoadErrorMessage},
		{project1055, project + "/environments", projectEnvironmentsLoadErrorMessage},
		{project1055, project + "/data-source-refs", "loading data-source references"},
		{project1055, project + "/environments/prod/data-source-bindings", "loading data-source bindings"},
	} {
		t.Run(tc.path+tc.key, func(t *testing.T) {
			key := "GET " + tc.key
			request1055(t, tc.path, "", map[string]reply1055{key: {503, "{}"}}, 503, tc.message)
			h := request1055(t, tc.path, "", map[string]reply1055{key: {401, "{}"}}, 303)
			require.Equal(t, loginRedirectPath(tc.path), h.Get("Location"))
		})
	}
}

func TestProjectEnvironmentReturn1055(t *testing.T) {
	const backend = org1055 + "/projects/default/environments/prod"
	for _, tc := range []struct {
		action, method string
		status         int
	}{
		{"default", "PUT", 200}, {"disable", "DELETE", 204},
	} {
		path := project1055 + "/prod/" + tc.action + "?section=configuration&environment_slug=dev"
		h := request1055(t, path, "protected_environment_confirmation=prod", map[string]reply1055{tc.method + " " + backend: {tc.status, "{}"}}, 303)
		target, err := url.Parse(h.Get("Location"))
		require.NoError(t, err)
		require.Equal(t, project1055, target.Path)
		require.Equal(t, "configuration", target.Query().Get("section"))
		require.Equal(t, "dev", target.Query().Get("environment_slug"))
		require.Equal(t, "prod", target.Query().Get("selected"))
		require.Equal(t, project1055+"?environment_slug=dev&selected=prod", target.Query().Get("list_return"))
	}
}

// Exercise handler validation independently of the outer path middleware.
func TestEnvironmentRouteScope1055(t *testing.T) {
	// Keep other inputs valid so a missing field cannot mask a missing slug check.
	form := url.Values{
		"name": {"Preview"}, "color": {"amber"}, "confirm_slug": {"valid"}, "environment_slug": {"valid"},
		"key": {"size"}, "value_type": {"text"}, "value": {"large"},
		"ticket": {"preview"}, "decision": {"decline"}, "grant_etag": {`"` + strings.Repeat("a", 64) + `"`},
	}.Encode()
	r := new(Router)
	const org = "/:slug"
	const env = org + "/:environmentSlug"
	const project = org + "/:projectSlug"
	const target = project + "/:environmentSlug"
	for _, tc := range []struct {
		name, route string
		handler     fiber.Handler
	}{
		{"catalog", org, r.handleOrganizationEnvironmentsPage},
		{"create", org, r.handleCreateEnvironmentSubmit},
		{"detail", env, r.handleOrganizationEnvironmentDetailPage},
		{"update", env, r.handleUpdateEnvironmentSubmit},
		{"delete", env, r.handleDeleteEnvironmentSubmit},
		{"variable", env, r.handleUpsertEnvironmentRuntimeVariableSubmit},
		{"remove variable", env + "/:runtimeVariableKey", r.handleDeleteEnvironmentRuntimeVariableSubmit},
		{"secret", env, r.handleUpsertEnvironmentSecretSubmit},
		{"remove secret", env + "/:environmentSecretKey", r.handleDeleteEnvironmentSecretSubmit},
		{"project", project, r.handleProjectEnvironmentsPage},
		{"enable", project, r.handleEnableProjectEnvironmentSubmit},
		{"default", target, r.handleSetDefaultProjectEnvironmentSubmit},
		{"disable", target, r.handleDisableProjectEnvironmentSubmit},
		{"comparison", org, r.handleRuntimeVariableComparison},
		{"definition", org, r.handleRuntimeVariableDefinitionSubmit},
		{"github", org, r.handleOrganizationGitHubPage},
		{"install", org, r.handleOrganizationGitHubConnect},
		{"authorize", org, r.handleOrganizationGitHubAuthorizeExisting},
		{"disconnect", org, r.handleOrganizationGitHubDisconnect},
		{"connections", org, r.handleProviderConnectionsPage},
		{"gitlab", org, r.handleOrganizationGitLabConnect},
		{"disconnect gitlab", org, r.handleOrganizationGitLabDisconnect},
		{"attach", org + "/:dsSlug", r.handleAttachOrganizationGitLabConnection},
		{"workspace review", org + "/:dsSlug", r.handleWorkspaceReview},
		{"grant review", org + "/:dsSlug", r.handleProviderGrantRevocationReview},
		{"secret review", env + "/:environmentSecretKey", r.handleEnvironmentSecretReview},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app := fiber.New()
			app.Post(tc.route, tc.handler)
			params := strings.Split(tc.route, "/")
			for i := 1; i < len(params); i++ {
				if strings.HasSuffix(params[i], "Key") {
					continue
				}
				values := make([]string, len(params))
				for j := 1; j < len(values); j++ {
					values[j] = "valid"
				}
				values[i] = "bad_slug"

				path := strings.Join(values, "/")
				req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(form))
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
				resp, err := app.Test(req)
				require.NoError(t, err)
				require.NoError(t, resp.Body.Close())
				require.Equal(t, 400, resp.StatusCode, params[i])
			}
		})
	}
}
