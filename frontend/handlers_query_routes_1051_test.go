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
	list1051      = "/orgs/acme-hq/queries"
	detail1051    = "/orgs/acme-hq/data-sources/orders/queries/recent"
	sources1051   = "/api/organizations/acme-hq/data-sources"
	source1051    = sources1051 + "/orders"
	queries1051   = source1051 + "/queries"
	query1051     = queries1051 + "/recent"
	dsJSON1051    = `{"slug":"orders","name":"Orders","type":"postgres","is_active":true}`
	queryJSON1051 = `{"slug":"recent","name":"Recent","data_source_slug":"orders","query_statement":{"type":"postgres","sql":"select 1"},"parameters":[{"name":"active","data_type":"boolean","is_required":true},{"name":"city","data_type":"text"},{"name":"day","data_type":"date"}]}`
	validForm1051 = "ds=orders&name=Recent&slug=recent&statement=select+1&statement_type=postgres"
)

func queryApp1051(t *testing.T, override func(http.ResponseWriter, *http.Request) bool) (*fiber.App, string) {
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
		case sources1051:
			writeJSON(w, `{"data_sources":[`+dsJSON1051+`,{"slug":"legacy","type":"unknown"}]}`)
		case source1051:
			writeJSON(w, dsJSON1051)
		case queries1051:
			writeJSON(w, `{"queries":[`+queryJSON1051+`],"next_cursor":"later","prev_cursor":"earlier"}`)
		case query1051:
			writeJSON(w, queryJSON1051)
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

type response1051 struct {
	header http.Header
	body   string
}

func request1051(t *testing.T, app *fiber.App, cookie, method, path, form string, hx bool, status int, want ...string) response1051 {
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
	return response1051{resp.Header, string(body)}
}

func TestQueryFormFeedback1051(t *testing.T) {
	t.Parallel()
	app, cookie := queryApp1051(t, func(http.ResponseWriter, *http.Request) bool { return false })
	for _, action := range []string{"create", "update"} {
		path := list1051
		if action == "update" {
			path = detail1051 + "/update"
		}
		for _, tc := range []struct{ form, want string }{
			{"ds=orders", "Query name is required."},
			{"ds=orders&name=Unsaved", "Query statement is required."},
			{validForm1051 + "&timeout_seconds=-1", "Timeout must be a positive integer."},
			{validForm1051 + "&param_name=id&param_type=bad", "Parameter data type is invalid."},
			{validForm1051 + "&param_name=id&param_name=id", "Parameter id is duplicated."},
			{"ds=orders&name=Unsaved&statement=select+{{id}}", "Parameter id is referenced in statement but not configured."},
		} {
			t.Run(action+"/"+tc.want, func(t *testing.T) {
				request1051(t, app, cookie, "POST", path, tc.form, false, 400, tc.want, `id="query-`+action+`-error"`)
			})
		}
	}
	request1051(t, app, cookie, "POST", list1051, "ds=orders&name=Unsaved&slug=bad!", true, 200, "Query slug is invalid.", `name="name" value="Unsaved"`, `role="alert"`)
	request1051(t, app, cookie, "POST", list1051, "name=Unsaved", false, 400, "Select a data source before creating a query.")
	request1051(t, app, cookie, "POST", detail1051+"/execute", "exec_active=maybe", true, 200, "Parameter active is invalid")
	request1051(t, app, cookie, "GET", list1051+"?ds=legacy", "", false, 200, "The query editor does not support this data source type.")
	request1051(t, app, cookie, "GET", list1051+"?ds=orders&openapi_operation=list", "", false, 400, "Select an HTTP data source with an imported OpenAPI schema.")
	request1051(t, app, cookie, "GET", list1051+"?ds=orders&error=Try+again", "", false, 200, "Try again")
}

func TestQueryBackendFeedback1051(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ method, path, form, backendMethod, backendPath, message string }{
		{"GET", list1051, "", "GET", sources1051, "Something went wrong while loading data sources for queries."},
		{"GET", list1051 + "?ds=orders&openapi_operation=list", "", "GET", source1051, "The imported operation could not be loaded."},
		{"GET", detail1051, "", "GET", query1051, "Something went wrong while loading query details."},
		{"POST", list1051, validForm1051, "GET", source1051, "Something went wrong while loading the selected data source."},
		{"POST", list1051, validForm1051, "POST", queries1051, "Something went wrong while creating the query."},
		{"POST", detail1051 + "/update", validForm1051, "GET", source1051, "Something went wrong while loading the selected data source."},
		{"POST", detail1051 + "/update", validForm1051, "PUT", query1051, "Something went wrong while updating the query."},
		{"POST", detail1051 + "/delete", "", "DELETE", query1051, "Something went wrong while deleting the query."},
		{"POST", detail1051 + "/restore", "", "POST", query1051 + "/restore", "Something went wrong while restoring the query."},
		{"POST", detail1051 + "/purge", "", "DELETE", query1051 + "/purge", "Something went wrong while purging the query."},
		{"POST", detail1051 + "/execute", "", "GET", query1051, "Something went wrong while loading query details for execution."},
		{"POST", detail1051 + "/execute", "exec_active=true", "POST", query1051 + "/execute", "Query execution failed."},
	} {
		t.Run(tc.message, func(t *testing.T) {
			for _, status := range []int{401, 503} {
				app, cookie := queryApp1051(t, func(w http.ResponseWriter, r *http.Request) bool {
					if r.Method != tc.backendMethod || r.URL.Path != tc.backendPath {
						return false
					}
					w.WriteHeader(status)
					writeJSON(w, "{}")
					return true
				})
				if status == 401 {
					response := request1051(t, app, cookie, tc.method, tc.path, tc.form, false, 303)
					require.Contains(t, response.header.Get("Location"), "/auth/login")
				} else {
					request1051(t, app, cookie, tc.method, tc.path, tc.form, false, status, tc.message)
				}
			}
		})
	}
}

func TestQueryEmptyExecution1051(t *testing.T) {
	t.Parallel()
	app, cookie := queryApp1051(t, func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path != query1051+"/execute" {
			return false
		}
		var input map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&input))
		assert.Equal(t, map[string]any{"active": false, "city": "Boston"}, input["parameters"])
		writeJSON(w, `{"result_type":"sql","type":"postgres","success":true,"payload":{"column_names":["id"],"rows":[],"row_count":0}}`)
		return true
	})
	request1051(t, app, cookie, "POST", detail1051+"/execute", "exec_active=false&exec_city=Boston", false, 200, "No rows returned", "Execution completed successfully.")
}

func TestQueryInvalidRouteSlugs1051(t *testing.T) {
	t.Parallel()
	app, cookie := queryApp1051(t, func(_ http.ResponseWriter, r *http.Request) bool {
		if strings.HasPrefix(r.URL.Path, sources1051) {
			t.Errorf("unexpected query request %s", r.URL.Path)
		}
		return false
	})
	for _, method := range []string{"GET", "POST"} {
		request1051(t, app, cookie, method, "/orgs/bad!/queries", "", false, 400, "invalid organization slug")
	}
	for _, action := range []string{"", "/update", "/delete", "/restore", "/purge", "/execute"} {
		method := "POST"
		if action == "" {
			method = "GET"
		}
		for _, part := range []struct{ slug, label string }{{"acme-hq", "organization"}, {"orders", "data source"}, {"recent", "query"}} {
			path := strings.Replace(detail1051, part.slug, "bad!", 1) + action
			request1051(t, app, cookie, method, path, "", false, 400, "invalid "+part.label+" slug")
		}
	}
}

func TestQueryListCursor1051(t *testing.T) {
	t.Parallel()
	app, cookie := queryApp1051(t, func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path != queries1051 {
			return false
		}
		assert.Equal(t, "prev", r.URL.Query().Get("direction"))
		assert.Equal(t, "a+b", r.URL.Query().Get("cursor"))
		writeJSON(w, `{"queries":[],"next_cursor":"page-two","prev_cursor":"page-zero"}`)
		return true
	})
	request1051(t, app, cookie, "GET", list1051+"?ds=orders&cursor=a%2Bb&direction=prev", "", false, 200, "page-two", "page-zero")
}

func TestQueryUpdateDestination1051(t *testing.T) {
	t.Parallel()
	app, cookie := queryApp1051(t, func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method != "PUT" || r.URL.Path != query1051 {
			return false
		}
		writeJSON(w, queryJSON1051)
		return true
	})
	response := request1051(t, app, cookie, "POST", detail1051+"/update", validForm1051+"&return_to=list", false, 303)
	require.Equal(t, list1051+"?ds=orders&query=recent", response.header.Get("Location"))
	const back = "?list_return=%2Forgs%2Facme-hq%2Fqueries%3Fds%3Dorders"
	response = request1051(t, app, cookie, "POST", detail1051+"/update"+back, validForm1051, false, 303)
	require.Equal(t, detail1051+back, response.header.Get("Location"))
}

func TestQueryExecuteFieldError1051(t *testing.T) {
	t.Parallel()
	app, cookie := queryApp1051(t, func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path != query1051+"/execute" {
			return false
		}
		w.WriteHeader(http.StatusBadRequest)
		writeJSON(w, `{"error":{"code":"VALIDATION_FAILED","message":"Invalid parameter","detailed_error":"city is too long"}}`)
		return true
	})
	request1051(t, app, cookie, "POST", detail1051+"/execute", "exec_active=true&exec_city=Boston", true, 200, `id="query-execution-error-summary"`, "Invalid parameter: city is too long")
}
