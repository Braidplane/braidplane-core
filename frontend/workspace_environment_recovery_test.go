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
	workspaceOrgPath                 = "/organizations/acme-hq"
	workspaceCatalogPath             = workspaceOrgPath + "/environments"
	workspaceProdPath                = workspaceCatalogPath + "/prod"
	workspaceProjectEnvironmentsPath = "/orgs/acme-hq/projects/default/environments"
	workspaceSheetPath               = "/orgs/acme-hq/data-sources/sheet"
)

type workspaceAPIReply struct {
	status int
	body   string
}

// Keys include the backend verb, path without the API mount prefix, and optional sorted query.
func checkWorkspaceResponse(t *testing.T, path, form string, replies map[string]workspaceAPIReply, want int, fragments ...string) http.Header {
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

func TestWorkspaceRecovery_EnvironmentValidation(t *testing.T) {
	for _, tc := range []struct{ path, form, message string }{
		{workspaceCatalogPath, "name=+", "Environment name is required."},
		{workspaceCatalogPath, "name=Preview&color=invalid", "Environment color is invalid."},
		{workspaceCatalogPath, "name=Preview&color=amber&slug=bad_slug", "Environment slug is invalid."},
		{workspaceProdPath + "/update", "name=+", "Environment name is required."},
		{workspaceProdPath + "/update", "name=Preview&color=invalid", "Environment color is invalid."},
		{workspaceProdPath + "/delete", "confirm_slug=dev", "Environment deletion was not confirmed."},
		{workspaceProdPath + "/runtime-variables", "key=+", "Runtime variable key is required."},
		{workspaceProdPath + "/runtime-variables", "key=size&value_type=bad", "Runtime variable type is invalid."},
		{workspaceProdPath + "/runtime-variables", "key=size&value_type=text", "Runtime variable value is required."},
		{workspaceProdPath + "/secrets", "key=+&value=synthetic-write-only", "Environment secret key is required."},
		{workspaceProdPath + "/secrets", "key=TOKEN", "Environment secret value is required."},
		{workspaceProjectEnvironmentsPath + "/enable", "environment_slug=bad_slug", "Environment slug is invalid."},
	} {
		t.Run(tc.message, func(t *testing.T) {
			checkWorkspaceResponse(t, tc.path, tc.form, nil, 400, tc.message)
			if strings.HasPrefix(tc.path, workspaceProdPath+"/") {
				checkWorkspaceResponse(t, tc.path, tc.form+"&return_to=full", nil, 400, tc.message, "Production")
			}
		})
	}
}

func TestWorkspaceRecovery_EnvironmentMutation(t *testing.T) {
	const projectAPI = workspaceOrgPath + "/projects/default/environments/prod"
	for _, tc := range []struct{ path, form, backend, message string }{
		{workspaceCatalogPath, "name=Preview&color=amber&protected=on", "POST " + workspaceCatalogPath, "creating the environment"},
		{workspaceProdPath + "/update", "name=Preview&color=amber", "PUT " + workspaceProdPath, "updating the environment"},
		{workspaceProdPath + "/delete", "confirm_slug=prod", "DELETE " + workspaceProdPath, "deleting the environment"},
		{workspaceProdPath + "/runtime-variables", "key=size&value_type=text&value=large", "PUT " + workspaceProdPath + "/runtime-variables/size", "Runtime variable could not be saved."},
		{workspaceProdPath + "/runtime-variables/size/delete", "protected_environment_confirmation=prod", "DELETE " + workspaceProdPath + "/runtime-variables/size", "Runtime variable could not be deleted."},
		{workspaceProdPath + "/secrets", "key=TOKEN&value=synthetic-write-only", "PUT " + workspaceProdPath + "/secrets/TOKEN", "Environment secret could not be saved."},
		{workspaceProdPath + "/secrets/TOKEN/delete", "protected_environment_confirmation=prod", "DELETE " + workspaceProdPath + "/secrets/TOKEN", "Environment secret could not be deleted."},
		{workspaceProjectEnvironmentsPath + "/enable", "environment_slug=prod", "PUT " + projectAPI, "enabling the project environment"},
		{workspaceProjectEnvironmentsPath + "/prod/default", "protected_environment_confirmation=prod", "PUT " + projectAPI, "setting the default environment"},
		{workspaceProjectEnvironmentsPath + "/prod/disable", "protected_environment_confirmation=prod", "DELETE " + projectAPI, "disabling the project environment"},
	} {
		t.Run(tc.path, func(t *testing.T) {
			failures := map[string]workspaceAPIReply{tc.backend: {409, "{}"}}
			checkWorkspaceResponse(t, tc.path, tc.form, failures, 409, tc.message)
			if tc.path == workspaceProdPath+"/update" || tc.path == workspaceProdPath+"/delete" {
				checkWorkspaceResponse(t, tc.path, tc.form+"&return_to=full", failures, 409, tc.message, "Production")
			}
			malformedStatus := 400
			if tc.path == workspaceCatalogPath {
				malformedStatus = 409
			}
			checkWorkspaceResponse(t, tc.path, tc.form, map[string]workspaceAPIReply{tc.backend: {malformedStatus, "{"}}, 500, tc.message)
			headers := checkWorkspaceResponse(t, tc.path, tc.form, map[string]workspaceAPIReply{tc.backend: {401, "{}"}}, 303)
			require.Equal(t, loginRedirectPath(tc.path), headers.Get("Location"))
		})
	}
}

func TestWorkspaceRecovery_EnvironmentDetailScope(t *testing.T) {
	checkWorkspaceResponse(t, workspaceCatalogPath+"/gone", "", nil, 404, "Environment was not found.")
	for _, tc := range []struct{ section, resource, message string }{
		{"variables", "runtime-variables", "loading runtime variables"},
		{"secrets", "secrets", "loading environment secrets"},
	} {
		path := workspaceProdPath + "?section=" + tc.section
		key := "GET " + workspaceProdPath + "/" + tc.resource
		checkWorkspaceResponse(t, path, "", map[string]workspaceAPIReply{key: {503, "{}"}}, 503, tc.message, "Production")
		h := checkWorkspaceResponse(t, path, "", map[string]workspaceAPIReply{key: {401, "{}"}}, 303)
		require.Equal(t, loginRedirectPath(path), h.Get("Location"))
	}
	h := checkWorkspaceResponse(t, workspaceProdPath+"/update?section=variables&list_return=%2Fcatalog&extra=omit", "return_to=full&name=Production&color=amber", map[string]workspaceAPIReply{"PUT " + workspaceProdPath: {200, "{}"}}, 303)
	require.Equal(t, workspaceProdPath+"?list_return=%2Fcatalog&section=variables", h.Get("Location"))
}

func TestWorkspaceRecovery_VariableComparison(t *testing.T) {
	const page = workspaceOrgPath + "/runtime-variables"
	const comparison = "GET " + workspaceOrgPath + "/runtime-variable-comparison"
	const edit = page + "?define=1&key=size"
	const definition = workspaceOrgPath + "/runtime-variable-definitions/size"
	const rows = `{"environments":[],"rows":[{"key":"size","definition":{"key":"size","description":"Saved size","value_type":"text"},"cells":[]}]}`
	for _, query := range []string{"?pipeline=orders", "?project=default", "?project=default&pipeline=orders"} {
		checkWorkspaceResponse(t, page+query, "", nil, 400)
	}
	checkWorkspaceResponse(t, page, "key=+", nil, 400)
	checkWorkspaceResponse(t, page, "action=delete&key=size", nil, 400)
	checkWorkspaceResponse(t, edit, "", map[string]workspaceAPIReply{comparison: {200, rows}}, 200, "Edit size", "Saved size", "Confirm protected environments")
	checkWorkspaceResponse(t, edit, "", map[string]workspaceAPIReply{comparison: {200, "{}"}}, 404, "definition could not be found")
	checkWorkspaceResponse(t, edit, "", map[string]workspaceAPIReply{comparison: {200, rows}, "GET " + workspaceCatalogPath: {503, "{}"}}, 503, "Environment protection could not be loaded")
	for _, reply := range []workspaceAPIReply{{502, "{}"}, {200, "{"}} {
		checkWorkspaceResponse(t, page, "", map[string]workspaceAPIReply{comparison: reply}, 502, "Runtime variables could not be loaded.")
	}
	checkWorkspaceResponse(t, edit, "description=New+size&value_type=text", map[string]workspaceAPIReply{"PUT " + definition: {409, "{}"}, comparison: {503, "{}"}}, 409, "definition could not be saved", "New size", "data-dirty-unsaved")
	checkWorkspaceResponse(t, page+"?key=size", "action=delete", map[string]workspaceAPIReply{"DELETE " + definition: {409, "{}"}, comparison: {200, rows}}, 409, "definition could not be saved", "Saved size")
	h := checkWorkspaceResponse(t, edit, "action=delete", map[string]workspaceAPIReply{"DELETE " + definition: {204, ""}}, 303)
	require.Equal(t, page, h.Get("Location"))
	version := page + "?project=default&pipeline=orders&spec_hash=" + bindingSetupHash
	key := "GET " + workspaceOrgPath + "/projects/default/pipelines/orders/versions/" + bindingSetupHash
	checkWorkspaceResponse(t, version, "", map[string]workspaceAPIReply{key: {404, "{}"}}, 404, "selected pipeline version could not be loaded")
	for _, tc := range []struct{ path, form, key string }{{version, "", key}, {page, "", comparison}, {edit, "action=delete", "DELETE " + definition}} {
		h := checkWorkspaceResponse(t, tc.path, tc.form, map[string]workspaceAPIReply{tc.key: {401, "{}"}}, 303)
		require.Equal(t, loginRedirectPath(tc.path), h.Get("Location"))
	}
}

func TestWorkspaceRecovery_EnvironmentReadFailures(t *testing.T) {
	const project = workspaceOrgPath + "/projects/default"
	for _, tc := range []struct{ path, key, message string }{
		{workspaceCatalogPath, workspaceCatalogPath, organizationEnvironmentsLoadErrorMessage},
		{workspaceProdPath, workspaceCatalogPath, organizationEnvironmentsLoadErrorMessage},
		{workspaceProjectEnvironmentsPath, workspaceCatalogPath, organizationEnvironmentsLoadErrorMessage},
		{workspaceProjectEnvironmentsPath, project + "/environments", projectEnvironmentsLoadErrorMessage},
		{workspaceProjectEnvironmentsPath, project + "/data-source-refs", "loading data-source references"},
		{workspaceProjectEnvironmentsPath, project + "/environments/prod/data-source-bindings", "loading data-source bindings"},
	} {
		t.Run(tc.path+tc.key, func(t *testing.T) {
			key := "GET " + tc.key
			checkWorkspaceResponse(t, tc.path, "", map[string]workspaceAPIReply{key: {503, "{}"}}, 503, tc.message)
			h := checkWorkspaceResponse(t, tc.path, "", map[string]workspaceAPIReply{key: {401, "{}"}}, 303)
			require.Equal(t, loginRedirectPath(tc.path), h.Get("Location"))
		})
	}
}

func TestWorkspaceRecovery_ProjectEnvironmentReturn(t *testing.T) {
	const backend = workspaceOrgPath + "/projects/default/environments/prod"
	for _, tc := range []struct {
		action, method string
		status         int
	}{
		{"default", "PUT", 200}, {"disable", "DELETE", 204},
	} {
		path := workspaceProjectEnvironmentsPath + "/prod/" + tc.action + "?section=configuration&environment_slug=dev"
		h := checkWorkspaceResponse(t, path, "protected_environment_confirmation=prod", map[string]workspaceAPIReply{tc.method + " " + backend: {tc.status, "{}"}}, 303)
		target, err := url.Parse(h.Get("Location"))
		require.NoError(t, err)
		require.Equal(t, workspaceProjectEnvironmentsPath, target.Path)
		require.Equal(t, "configuration", target.Query().Get("section"))
		require.Equal(t, "dev", target.Query().Get("environment_slug"))
		require.Equal(t, "prod", target.Query().Get("selected"))
		require.Equal(t, workspaceProjectEnvironmentsPath+"?environment_slug=dev&selected=prod", target.Query().Get("list_return"))
	}
}

// Exercise handler validation independently of the outer path middleware.
func TestWorkspaceRecovery_EnvironmentRouteScope(t *testing.T) {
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
