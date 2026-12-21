package frontend

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gofiber/fiber/v3"
	"github.com/gofiber/fiber/v3/middleware/session"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	ordersQueryListPath        = "/orgs/acme-hq/queries"
	recentOrdersQueryPath      = "/orgs/acme-hq/data-sources/orders/queries/recent"
	ordersQuerySourcesAPIPath  = "/api/organizations/acme-hq/data-sources"
	ordersQuerySourceAPIPath   = ordersQuerySourcesAPIPath + "/orders"
	ordersQueriesAPIPath       = ordersQuerySourceAPIPath + "/queries"
	recentOrdersQueryAPIPath   = ordersQueriesAPIPath + "/recent"
	ordersQuerySourceJSON      = `{"slug":"orders","name":"Orders","type":"postgres","is_active":true}`
	recentOrdersQueryJSON      = `{"slug":"recent","name":"Recent","data_source_slug":"orders","query_statement":{"type":"postgres","sql":"select 1"},"parameters":[{"name":"active","data_type":"boolean","is_required":true},{"name":"city","data_type":"text"},{"name":"day","data_type":"date"}]}`
	validRecentOrdersQueryForm = "ds=orders&name=Recent&slug=recent&statement=select+1&statement_type=postgres"
)

func newQueryRouteFixture(t *testing.T, override func(http.ResponseWriter, *http.Request) bool) (*fiber.App, string) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if handleTestAdminRolePermissions(w, r) || override(w, r) {
			return
		}
		if r.Method != http.MethodGet {
			t.Errorf("unexpected mutation %s %s", r.Method, r.URL.Path)
			w.WriteHeader(500)
			return
		}
		switch r.URL.Path {
		case "/api/organizations":
			writeJSON(w, `{"organizations":[{"slug":"acme-hq","name":"Acme","member_role":"admin"}]}`)
		case ordersQuerySourcesAPIPath:
			writeJSON(w, `{"data_sources":[`+ordersQuerySourceJSON+`,{"slug":"legacy","type":"unknown"}]}`)
		case ordersQuerySourceAPIPath:
			writeJSON(w, ordersQuerySourceJSON)
		case ordersQueriesAPIPath:
			writeJSON(w, `{"queries":[`+recentOrdersQueryJSON+`],"next_cursor":"later","prev_cursor":"earlier"}`)
		case recentOrdersQueryAPIPath:
			writeJSON(w, recentOrdersQueryJSON)
		default:
			w.WriteHeader(404)
		}
	}))
	t.Cleanup(server.Close)
	store := session.NewStore()
	router, err := newHandlerTestRouter(server.URL, slog.New(slog.DiscardHandler), store)
	require.NoError(t, err)
	app := fiber.New()
	registerTestSessionRoute(app, store)
	router.RegisterRoutes(app, CommunityPresentation{})
	return app, getAuthenticatedSessionCookie(t, app)
}

type queryRoutePageResponse struct {
	header http.Header
	body   string
}

func requestQueryRoutePage(t *testing.T, app *fiber.App, cookie, method, path, form string, hx bool, status int, want ...string) queryRoutePageResponse {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(form))
	req.Header.Set("Cookie", cookie)
	req.Header.Set("Content-Type", fiber.MIMEApplicationForm)
	if hx {
		req.Header.Set("HX-Request", "true")
	}
	addCSRFToken(t, app, req)
	resp, err := app.Test(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, status, resp.StatusCode, "%s", path)
	for _, fragment := range want {
		require.Contains(t, string(body), fragment, "%s", path)
	}
	return queryRoutePageResponse{resp.Header, string(body)}
}

func TestQueryRouteFormValidationFeedback(t *testing.T) {
	t.Parallel()
	app, cookie := newQueryRouteFixture(t, func(http.ResponseWriter, *http.Request) bool { return false })
	for _, action := range []string{"create", "update"} {
		path := ordersQueryListPath
		if action == "update" {
			path = recentOrdersQueryPath + "/update"
		}
		for _, tc := range []struct{ form, want string }{
			{"ds=orders", "Query name is required."},
			{"ds=orders&name=Unsaved", "Query statement is required."},
			{validRecentOrdersQueryForm + "&timeout_seconds=-1", "Timeout must be a positive integer."},
			{validRecentOrdersQueryForm + "&param_name=id&param_type=bad", "Parameter data type is invalid."},
			{validRecentOrdersQueryForm + "&param_name=id&param_name=id", "Parameter id is duplicated."},
			{"ds=orders&name=Unsaved&statement=select+{{id}}", "Parameter id is referenced in statement but not configured."},
		} {
			t.Run(action+"/"+tc.want, func(t *testing.T) {
				requestQueryRoutePage(t, app, cookie, "POST", path, tc.form, false, 400, tc.want, `id="query-`+action+`-error"`)
			})
		}
	}
	requestQueryRoutePage(t, app, cookie, "POST", ordersQueryListPath, "ds=orders&name=Unsaved&slug=bad!", true, 200, "Query slug is invalid.", `name="name" value="Unsaved"`, `role="alert"`)
	requestQueryRoutePage(t, app, cookie, "POST", ordersQueryListPath, "name=Unsaved", false, 400, "Select a data source before creating a query.")
	requestQueryRoutePage(t, app, cookie, "POST", recentOrdersQueryPath+"/execute", "exec_active=maybe", true, 200, "Parameter active is invalid")
	requestQueryRoutePage(t, app, cookie, "GET", ordersQueryListPath+"?ds=legacy", "", false, 200, "The query editor does not support this data source type.")
	requestQueryRoutePage(t, app, cookie, "GET", ordersQueryListPath+"?ds=orders&openapi_operation=list", "", false, 400, "Select an HTTP data source with an imported OpenAPI schema.")
	requestQueryRoutePage(t, app, cookie, "GET", ordersQueryListPath+"?ds=orders&error=Try+again", "", false, 200, "Try again")
}

func TestQueryRouteBackendFailureFeedback(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ method, path, form, backendMethod, backendPath, message string }{
		{"GET", ordersQueryListPath, "", "GET", ordersQuerySourcesAPIPath, "Something went wrong while loading data sources for queries."},
		{"GET", ordersQueryListPath + "?ds=orders&openapi_operation=list", "", "GET", ordersQuerySourceAPIPath, "The imported operation could not be loaded."},
		{"GET", recentOrdersQueryPath, "", "GET", recentOrdersQueryAPIPath, "Something went wrong while loading query details."},
		{"POST", ordersQueryListPath, validRecentOrdersQueryForm, "GET", ordersQuerySourceAPIPath, "Something went wrong while loading the selected data source."},
		{"POST", ordersQueryListPath, validRecentOrdersQueryForm, "POST", ordersQueriesAPIPath, "Something went wrong while creating the query."},
		{"POST", recentOrdersQueryPath + "/update", validRecentOrdersQueryForm, "GET", ordersQuerySourceAPIPath, "Something went wrong while loading the selected data source."},
		{"POST", recentOrdersQueryPath + "/update", validRecentOrdersQueryForm, "PUT", recentOrdersQueryAPIPath, "Something went wrong while updating the query."},
		{"POST", recentOrdersQueryPath + "/delete", "", "DELETE", recentOrdersQueryAPIPath, "Something went wrong while deleting the query."},
		{"POST", recentOrdersQueryPath + "/restore", "", "POST", recentOrdersQueryAPIPath + "/restore", "Something went wrong while restoring the query."},
		{"POST", recentOrdersQueryPath + "/purge", "", "DELETE", recentOrdersQueryAPIPath + "/purge", "Something went wrong while purging the query."},
		{"POST", recentOrdersQueryPath + "/execute", "", "GET", recentOrdersQueryAPIPath, "Something went wrong while loading query details for execution."},
		{"POST", recentOrdersQueryPath + "/execute", "exec_active=true", "POST", recentOrdersQueryAPIPath + "/execute", "Query execution failed."},
	} {
		t.Run(tc.message, func(t *testing.T) {
			for _, status := range []int{401, 503} {
				app, cookie := newQueryRouteFixture(t, func(w http.ResponseWriter, r *http.Request) bool {
					if r.Method != tc.backendMethod || r.URL.Path != tc.backendPath {
						return false
					}
					w.WriteHeader(status)
					writeJSON(w, "{}")
					return true
				})
				if status == 401 {
					response := requestQueryRoutePage(t, app, cookie, tc.method, tc.path, tc.form, false, 303)
					require.Contains(t, response.header.Get("Location"), "/auth/login")
				} else {
					requestQueryRoutePage(t, app, cookie, tc.method, tc.path, tc.form, false, status, tc.message)
				}
			}
		})
	}
}

func TestQueryRouteEmptyExecutionResults(t *testing.T) {
	t.Parallel()
	app, cookie := newQueryRouteFixture(t, func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path != recentOrdersQueryAPIPath+"/execute" {
			return false
		}
		var input map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&input))
		assert.Equal(t, map[string]any{"active": false, "city": "Boston"}, input["parameters"])
		writeJSON(w, `{"result_type":"sql","type":"postgres","success":true,"payload":{"column_names":["id"],"rows":[],"row_count":0}}`)
		return true
	})
	requestQueryRoutePage(t, app, cookie, "POST", recentOrdersQueryPath+"/execute", "exec_active=false&exec_city=Boston", false, 200, "No rows returned", "Execution completed successfully.")
}

func TestQueryRouteRejectsInvalidSlugs(t *testing.T) {
	t.Parallel()
	app, cookie := newQueryRouteFixture(t, func(_ http.ResponseWriter, r *http.Request) bool {
		if strings.HasPrefix(r.URL.Path, ordersQuerySourcesAPIPath) {
			t.Errorf("unexpected query request %s", r.URL.Path)
		}
		return false
	})
	for _, method := range []string{"GET", "POST"} {
		requestQueryRoutePage(t, app, cookie, method, "/orgs/bad!/queries", "", false, 400, "invalid organization slug")
	}
	for _, action := range []string{"", "/update", "/delete", "/restore", "/purge", "/execute"} {
		method := "POST"
		if action == "" {
			method = "GET"
		}
		for _, part := range []struct{ slug, label string }{{"acme-hq", "organization"}, {"orders", "data source"}, {"recent", "query"}} {
			path := strings.Replace(recentOrdersQueryPath, part.slug, "bad!", 1) + action
			requestQueryRoutePage(t, app, cookie, method, path, "", false, 400, "invalid "+part.label+" slug")
		}
	}
}

func TestQueryRouteListCursorRoundTrip(t *testing.T) {
	t.Parallel()
	app, cookie := newQueryRouteFixture(t, func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path != ordersQueriesAPIPath {
			return false
		}
		assert.Equal(t, "prev", r.URL.Query().Get("direction"))
		assert.Equal(t, "a+b", r.URL.Query().Get("cursor"))
		writeJSON(w, `{"queries":[],"next_cursor":"page-two","prev_cursor":"page-zero"}`)
		return true
	})
	requestQueryRoutePage(t, app, cookie, "GET", ordersQueryListPath+"?ds=orders&cursor=a%2Bb&direction=prev", "", false, 200, "page-two", "page-zero")
}

func TestQueryRouteUpdateReturnDestination(t *testing.T) {
	t.Parallel()
	app, cookie := newQueryRouteFixture(t, func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method != "PUT" || r.URL.Path != recentOrdersQueryAPIPath {
			return false
		}
		writeJSON(w, recentOrdersQueryJSON)
		return true
	})
	response := requestQueryRoutePage(t, app, cookie, "POST", recentOrdersQueryPath+"/update", validRecentOrdersQueryForm+"&return_to=list", false, 303)
	require.Equal(t, ordersQueryListPath+"?ds=orders&query=recent", response.header.Get("Location"))
	const back = "?list_return=%2Forgs%2Facme-hq%2Fqueries%3Fds%3Dorders"
	response = requestQueryRoutePage(t, app, cookie, "POST", recentOrdersQueryPath+"/update"+back, validRecentOrdersQueryForm, false, 303)
	require.Equal(t, recentOrdersQueryPath+back, response.header.Get("Location"))
}

func TestQueryRouteExecutionParameterAlert(t *testing.T) {
	t.Parallel()
	app, cookie := newQueryRouteFixture(t, func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path != recentOrdersQueryAPIPath+"/execute" {
			return false
		}
		w.WriteHeader(http.StatusBadRequest)
		writeJSON(w, `{"error":{"code":"VALIDATION_FAILED","message":"Invalid parameter","detailed_error":"city is too long"}}`)
		return true
	})
	requestQueryRoutePage(t, app, cookie, "POST", recentOrdersQueryPath+"/execute", "exec_active=true&exec_city=Boston", true, 200, `id="query-execution-error-summary"`, "Invalid parameter: city is too long")
}
