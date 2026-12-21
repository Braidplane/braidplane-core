package frontend

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Braidplane/braidplane-core/frontend/views"
	"github.com/a-h/templ"
	"github.com/gofiber/fiber/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDashboardHostPreservesTenantScopeAndSession(t *testing.T) {
	t.Parallel()
	router := newOperationsPageTestRouter(t, func(w http.ResponseWriter, r *http.Request) {
		if !handleAlertsCommonTestAPI(w, r, "admin") {
			w.WriteHeader(404)
		}
	})
	host := routerManagedHost{router: router}
	require.Equal(t, router.apiBaseURL, host.APIBaseURL())
	app := fiber.New()
	app.Get("/dashboard", func(c fiber.Ctx) error {
		if c.Get("Cookie") == "" {
			return host.RedirectToLogin(c, "/dashboard")
		}
		req := httptest.NewRequestWithContext(c.Context(), "GET", "/api/organizations", nil)
		if err := host.RequestEditor(c)(c.Context(), req); err != nil {
			return err
		}
		assert.Equal(t, "session=synthetic", req.Header.Get("Cookie"))
		org := host.OrganizationPage(c, "Alerts", "acme-hq")
		assert.Equal(t, "acme-hq", org.Shell.ActiveOrganizationSlug)
		assert.True(t, org.CanDelete)
		project := host.ProjectPage(c, "Runs", "acme-hq", "ops")
		assert.Equal(t, "ops", project.Shell.ActiveProjectSlug)
		assert.Equal(t, "acme-hq", project.Shell.ActiveOrganizationSlug)
		assert.True(t, project.CanUpdateProjects)
		return host.Render(c, templ.Raw("Scoped dashboard"))
	})
	resp, err := app.Test(httptest.NewRequestWithContext(t.Context(), "GET", "/dashboard", nil))
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, 303, resp.StatusCode)
	require.Contains(t, resp.Header.Get("Location"), "return_to=%2Fdashboard")
	req := httptest.NewRequestWithContext(t.Context(), "GET", "/dashboard", nil)
	req.Header.Set("Cookie", "session=synthetic")
	resp, err = app.Test(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, "Scoped dashboard", string(body))
}

func TestDashboardPresentationRestrictsAnalyticsToConfiguredOrigins(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		hostname, origin, id string
		origins              []string
	}{
		{"public.example", "http://public.example", "G-TEST", []string{"http://main.example", "http://public.example"}},
		{"unknown.example", "http://main.example", "", []string{"http://main.example"}},
		{"unknown.example", "", "", nil},
	} {
		router := &Router{}
		router.SetApplicationURL("https://app.example/")
		router.SetPublicOrigins(tc.origins)
		router.SetPublicAnalytics(map[string]string{"http://public.example": "G-TEST"})
		app := fiber.New()
		app.Get("/", func(c fiber.Ctx) error {
			presentation := (routerManagedHost{router: router}).PublicPresentation(c)
			assert.Equal(t, tc.origin, presentation.PublicOrigin)
			assert.Equal(t, tc.id, presentation.GA4MeasurementID)
			assert.Equal(t, "https://app.example", presentation.ApplicationURL)
			return c.SendStatus(200)
		})
		resp, err := app.Test(httptest.NewRequestWithContext(t.Context(), "GET", "http://"+tc.hostname+"/", nil))
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		require.Equal(t, 200, resp.StatusCode)
	}
}

func TestDashboardInventoryHandlesMissingTargetsAndStalledQueryPages(t *testing.T) {
	t.Parallel()
	for _, code := range []int{200, 403} {
		router := newOperationsPageTestRouter(t, func(w http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/environments") {
				w.WriteHeader(code)
			}
			writeJSON(w, "{}")
		})
		shell := views.AuthenticatedShellData{ActiveOrganizationSlug: "acme-hq", ActiveProjectSlug: "ops"}
		var data views.DashboardData
		_, expired := router.loadDashboardRuntimeScope(t.Context(), "", nil, shell, &data)
		require.False(t, expired)
		require.Equal(t, code == 403, data.ProjectScope.EnvironmentsUnavailable)
		if code == 403 {
			require.Equal(t, "Runtime targets are unavailable.", data.ProjectScope.EnvironmentMessage)
		} else {
			require.Equal(t, dashboardNoRuntimeTargetMessage, data.ProjectScope.EnvironmentMessage)
		}
		require.False(t, router.loadDashboardPipelineData(t.Context(), "", shell, &data))
		require.True(t, data.PipelineStatus.DeploymentsUnavailable)
	}
	for _, cursor := range []string{" ", "loop"} {
		var calls atomic.Int32
		expected := int32(1)
		if cursor == "loop" {
			expected = 2
		}
		router := newOperationsPageTestRouter(t, func(w http.ResponseWriter, r *http.Request) {
			if calls.Add(1) > expected {
				t.Error("unexpected extra query page")
				w.WriteHeader(500)
				return
			}
			writeJSON(w, `{"queries":[{}],"has_more":true,"next_cursor":"`+cursor+`"}`)
		})
		count, status, _, err := router.countDataSourceQueriesViaAPI(t.Context(), "", "acme-hq", "ledger", false)
		require.Equal(t, expected, calls.Load())
		if cursor == "loop" {
			require.Error(t, err)
			require.Zero(t, count)
			require.Equal(t, 500, status)
		} else {
			require.NoError(t, err)
			require.Equal(t, 1, count)
			require.Equal(t, 200, status)
		}
	}
}

func TestOperationalPagesReportMalformedBackendResponses(t *testing.T) {
	t.Parallel()
	const runtime = "/projects/ops/environments/prod"
	const review = runtime + "/proof-observation-reviews/review"
	for _, tc := range []struct {
		route, apiPath, form string
		status               int
		message              string
	}{
		{"/projects/ops/runs", runtime + "/runs", "", 500, "Something went wrong while loading pipeline runs."},
		{"/projects/ops/schedules", runtime + "/pipeline-triggers", "", 500, "Something went wrong while loading pipeline schedules."},
		{"/projects/ops/schedules/ledger", runtime + "/pipeline-triggers/ledger", "", 500, "Something went wrong while loading schedule details."},
		{"/notifications", "/notifications", "", 500, "Something went wrong while loading notifications."},
		{"/alerts", "/alert-destinations", "", 500, "Alert destination details are unavailable"},
		{"/alerts?tab=policies", "/alert-policies", "", 500, "Alert policy details are unavailable"},
		{"/alerts?tab=policies&policy_slug=ledger", "/alert-policies/ledger", "", 503, "Alert policy details are unavailable"},
		{"/alerts?destination_slug=ledger", "/alert-destinations/ledger", "", 503, "Alert destination details are unavailable"},
		{"/events?event_class=security_audit", "/security-audit-events", "", 500, "Something went wrong while loading activity."},
		{"/events/export", "/security-audit-events/export", "", 500, "Unable to export security audit events."},
		{"/projects/ops/proof-receipts", runtime + "/proof-receipts", "", 502, "Proof receipt history is unavailable. Try again."},
		{runtime + "/proof-receipts/id", runtime + "/proof-receipts/id", "", 500, "Proof receipt is unavailable."},
		{review, review, "", 502, "Bad Gateway"},
		{review, review, "confirm=true", 502, "Bad Gateway"},
		{"/data-sources/ledger/proof", "/data-sources/ledger/proof", "", 503, "Proof configuration is unavailable."},
		{"/data-sources/ledger/proof", "/data-sources/ledger/proof", "enabled=on", 503, "Proof configuration is unavailable."},
	} {
		t.Run(tc.route, func(t *testing.T) {
			status, body, _ := requestOperationsPage(t, operationsOrgPath+tc.route, tc.form, func(w http.ResponseWriter, r *http.Request) bool {
				if r.URL.Path != "/api/organizations/acme-hq"+tc.apiPath {
					return false
				}
				if tc.route == "/events/export" {
					w.WriteHeader(401)
				}
				writeJSON(w, "{")
				return true
			})
			require.Equal(t, tc.status, status)
			require.Contains(t, body, tc.message)
		})
	}
}
