package frontend

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
	"github.com/Braidplane/braidplane-core/frontend/views"
	"github.com/gofiber/fiber/v3"
	"github.com/gofiber/fiber/v3/middleware/session"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOperationalRoutesRejectMalformedResourceIdentifiers(t *testing.T) {
	t.Parallel()
	// Each resource identifier must be checked before submitting the mutation.
	const replay = "/projects/ops/schedules/ledger/deliveries/evt/replay"
	const recovery = "/projects/ops/runs/run-1/recover"
	for _, tc := range []struct{ route, form string }{
		{"/events", ""},
		{"/events/export", ""},
		{"/notifications", ""},
		{"/notifications/notice/acknowledge", "submit=true"},
		{"/alerts", ""},
		{"/alerts/policies/selector-options", ""},
		{"/alerts/destinations", "name=Ops"},
		{"/alerts/policies", "name=Ops"},
		{"/alerts/destinations/ops-email/update", "name=Ops"},
		{"/alerts/destinations/ops-email/test", "test=1"},
		{"/alerts/destinations/ops-email/delete", "destination_confirmation=ops-email"},
		{"/alerts/policies/critical/update", "name=Ops"},
		{"/alerts/policies/critical/delete", "policy_confirmation=critical"},
		{"/alerts/connections", ""},
		{"/alerts/connections", "name=Ops"},
		{"/alerts/connections/chat/connect", "provider=slack"},
		{"/alerts/connections/chat/disconnect", "provider=slack"},
		{"/projects/ops/runs", ""},
		{"/projects/ops/runs/run-1", ""},
		{"/projects/ops/schedules", ""},
		{"/projects/ops/schedules/ledger", ""},
		{replay, "environment_slug=prod"},
		{recovery, "environment_slug=prod"},
		{"/projects/ops/proof-receipts", ""},
		{"/projects/ops/environments/prod/proof-receipts/receipt", ""},
		{"/projects/ops/environments/prod/proof-observation-reviews/review", ""},
		{"/data-sources/source/proof", ""},
		{"/data-sources/source/proof", "enabled=true"},
		{"/projects/ops/pipelines/sync/environments/prod/recency", ""},
	} {
		parts := strings.Split(operationsOrgPath+tc.route, "/")
		for i, part := range parts {
			switch part {
			case "acme-hq", "notice", "ops-email", "critical", "chat", "ops", "run-1", "ledger", "evt", "prod", "receipt", "review", "source", "sync":
			default:
				continue
			}
			invalid := append([]string(nil), parts...)
			invalid[i] = "Bad!"
			route := strings.Join(invalid, "/")
			t.Run(route, func(t *testing.T) {
				status, _, _ := requestOperationsPage(t, route, tc.form, func(w http.ResponseWriter, r *http.Request) bool {
					assert.Equal(t, http.MethodGet, r.Method)
					assert.NotContains(t, r.URL.Path, "Bad!")
					return false
				})
				require.Equal(t, 400, status)
			})
		}
	}
	for _, route := range []string{replay, recovery} {
		status, _, _ := requestOperationsPage(t, operationsOrgPath+route, "environment_slug=Bad!", rejectOperationsPageWrites(t))
		require.Equal(t, 400, status)
	}
	status, body, _ := requestOperationsPage(t, operationsProjectPath+"/runs/run-1?environment_slug=prod&progress_events=-1", "", rejectOperationsPageWrites(t))
	require.Equal(t, 400, status)
	require.Contains(t, body, "invalid progress cursor")
}

func newOperationsPageTestRouter(t *testing.T, handler http.HandlerFunc) *Router {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		handler(w, r)
	}))
	t.Cleanup(server.Close)
	router, err := newHandlerTestRouter(server.URL, slog.New(slog.DiscardHandler), session.NewStore())
	require.NoError(t, err)
	return router
}

func TestAlertSelectorsHandleRestrictedScopesAndProjectPagination(t *testing.T) {
	t.Parallel()
	const selector = operationsOrgPath + "/alerts/policies/selector-options?scope=project_environment&project_slug=ops&environment_slug=stale&source_kind=pipeline_run&source_action=create"
	for _, endpoint := range []string{"/projects", "/environments", "/alert-policy-source-metadata"} {
		t.Run(endpoint, func(t *testing.T) {
			for _, code := range []int{401, 403} {
				var calls atomic.Int32
				status, body, location := requestOperationsPage(t, selector, "", func(w http.ResponseWriter, r *http.Request) bool {
					if !strings.HasSuffix(r.URL.Path, endpoint) {
						return false
					}
					calls.Add(1)
					w.WriteHeader(code)
					writeJSON(w, "{}")
					return true
				})
				require.Positive(t, calls.Load())
				if code == 401 {
					require.Equal(t, 303, status)
					require.Contains(t, location, "/auth/login")
					continue
				}
				require.Equal(t, 200, status)
				require.Contains(t, body, views.AlertPolicyCreateSelectorID())
				if endpoint == "/environments" {
					require.Contains(t, body, `value="stale" selected`)
				} else {
					require.NotContains(t, body, `value="stale" selected`)
				}
			}
		})
	}
	for _, cursor := range []string{"", "loop", "page2"} {
		t.Run("cursor-"+cursor, func(t *testing.T) {
			var calls atomic.Int32
			router := newOperationsPageTestRouter(t, func(w http.ResponseWriter, r *http.Request) {
				n := calls.Add(1)
				if n > 2 {
					t.Error("continued after repeated cursor")
					w.WriteHeader(500)
					return
				}
				if n == 2 {
					assert.Equal(t, cursor, r.URL.Query().Get("cursor"))
					assert.Equal(t, "next", r.URL.Query().Get("direction"))
					if cursor == "page2" {
						writeJSON(w, `{"projects":[{"slug":"alpha"},{}]}`)
						return
					}
				}
				writeJSON(w, `{"projects":[{"slug":"zulu","name":"Zulu"}],"has_more":true,"next_cursor":"`+cursor+`"}`)
			})
			options, status, _, err := router.alertPolicyProjectOptionsViaAPI(t.Context(), "", "acme-hq")
			if cursor == "page2" {
				require.NoError(t, err)
				require.Equal(t, []views.AlertFormOption{{Value: "alpha", Label: "alpha"}, {Value: "zulu", Label: "Zulu (zulu)"}}, options)
			} else {
				require.Error(t, err)
				require.Equal(t, 500, status)
				require.Empty(t, options)
			}
		})
	}
	require.Equal(t, []views.AlertFormOption{{Value: "sync", Label: "sync"}}, alertPolicySourceRefOptionsFromAPI([]api.AlertPolicySourceRefOption{{}, {Value: "sync"}}))
	require.Empty(t, alertPolicyEnvironmentOptions([]api.ProjectEnvironment{{}}))
}

func TestDashboardPanelFailuresStayIsolatedUnlessSessionExpires(t *testing.T) {
	t.Parallel()
	shell := views.AuthenticatedShellData{ActiveOrganizationSlug: "acme-hq", ActiveProjectSlug: "ops", ActiveEnvironmentSlug: "prod"}
	for _, endpoint := range []string{"runs", "succeeded", "failed", "pipelines", "pipeline-deployments", "data-source-refs", "data-source-bindings", "data-sources", "queries"} {
		t.Run(endpoint, func(t *testing.T) {
			for _, code := range []int{401, 503} {
				router := newOperationsPageTestRouter(t, func(w http.ResponseWriter, r *http.Request) {
					target := strings.HasSuffix(r.URL.Path, "/"+endpoint)
					if strings.HasSuffix(r.URL.Path, "/runs") {
						filter := r.URL.Query().Get("status")
						target = (endpoint == "runs" && filter == "") || filter == endpoint
					}
					if target {
						w.WriteHeader(code)
						writeJSON(w, "{}")
						return
					}
					writeJSON(w, `{"data_sources":[{"slug":"ledger"}],"data_source_refs":[{"slug":"ledger"}],"pipelines":[],"runs":[]}`)
				})
				var data views.DashboardData
				var expired bool
				switch endpoint {
				case "runs", "succeeded", "failed":
					expired = router.loadDashboardRunData(t.Context(), "", shell, &data)

					if code == 503 {
						require.Equal(t, endpoint == "runs", data.RecentRuns.Unavailable)
						require.Equal(t, endpoint == "failed", data.IncidentQueue.Unavailable)
						if endpoint == "runs" {
							require.Equal(t, "Recent runs are unavailable.", data.RecentRuns.Message)
							require.Equal(t, "No failed runs returned for this runtime target.", data.IncidentQueue.Message)
						}
					}
					if endpoint == "failed" && code == 503 {
						require.Equal(t, "Failed runs are unavailable.", data.IncidentQueue.Message)
					}
				case "pipelines", "pipeline-deployments":
					expired = router.loadDashboardPipelineData(t.Context(), "", shell, &data)
					if code == 503 {
						require.Equal(t, endpoint == "pipelines", data.PipelineStatus.Unavailable)
						require.Equal(t, endpoint == "pipeline-deployments", data.PipelineStatus.DeploymentsUnavailable)
					}
				case "data-source-refs", "data-source-bindings":
					expired = router.loadDashboardContractData(t.Context(), "", shell, &data)
					if code == 503 {
						require.True(t, data.ContractChecks.Unavailable)
					}
				default:
					expired = router.loadDashboardInventoryData(t.Context(), "", shell, &data)
					if code == 503 {
						require.True(t, data.QueryInventory.Unavailable)
					}
				}
				require.Equal(t, code == 401, expired)

			}
		})
	}
}

func TestDashboardScopeAndRunLoadersPropagateSessionExpiry(t *testing.T) {
	t.Parallel()
	for _, endpoint := range []string{"/projects", "/environments", "/runs"} {
		router := newOperationsPageTestRouter(t, func(w http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, endpoint) {
				w.WriteHeader(401)
				writeJSON(w, "{}")
				return
			}
			if !handleAlertsCommonTestAPI(w, r, "admin") {
				writeJSON(w, "{}")
			}
		})
		app := fiber.New()
		app.Get("/", func(c fiber.Ctx) error {
			_, _, expired := router.loadDashboardData(c, views.AuthenticatedShellData{ActiveOrganizationSlug: "acme-hq", ActiveProjectSlug: "ops"})
			if expired {
				return c.SendStatus(401)
			}
			return c.SendStatus(200)
		})
		resp, err := app.Test(httptest.NewRequestWithContext(t.Context(), "GET", "/?project_slug=ops", nil))
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		require.Equal(t, 401, resp.StatusCode, endpoint)
	}
}

func TestNotificationInboxScopesDeliveryEvidenceToMatchingRecords(t *testing.T) {
	t.Parallel()
	for _, code := range []int{200, 401, 502} {
		var calls atomic.Int32
		status, body, location := requestOperationsPage(t, operationsOrgPath+"/notifications", "", func(w http.ResponseWriter, r *http.Request) bool {
			switch r.URL.Path {
			case "/api/organizations/acme-hq/notifications":
				writeJSON(w, `{"notifications":[{"slug":"incident","summary":"Ledger failed","severity":"critical","notification_type":"pipeline.run_failed","lifecycle_state":"open"}]}`)
			case "/api/organizations/acme-hq/alert-delivery-attempts":
				calls.Add(1)
				assert.Equal(t, "incident", r.URL.Query().Get("notification_slugs"))
				assert.Equal(t, "5", r.URL.Query().Get("limit_per_notification"))
				if code == 502 {
					writeJSON(w, "{")
					return true
				}
				w.WriteHeader(code)
				writeJSON(w, `{"alert_delivery_attempts":[{"notification_record_slug":"incident","destination_name":"Primary pager","status":"sent"},{"notification_record_slug":"other","destination_name":"Unrelated pager","status":"failed"}]}`)
			default:
				return false
			}
			return true
		})
		require.EqualValues(t, 1, calls.Load())
		if code == 401 {
			require.Equal(t, 303, status)
			require.Contains(t, location, "/auth/login")
			continue
		}
		require.Equal(t, 200, status)
		require.Contains(t, body, "Ledger failed")
		require.NotContains(t, body, "Unrelated pager")
		if code == 200 {
			require.Contains(t, body, "Primary pager")
		} else {
			require.Contains(t, body, "Delivery status is unknown.")
		}
	}
}

func TestNotificationLifecycleFailuresPreserveFiltersOrRedirect(t *testing.T) {
	t.Parallel()
	for _, action := range []string{"acknowledge", "resolve"} {
		for _, code := range []int{401, 403, 500} {
			var calls atomic.Int32
			path := "/notifications/notice/" + action
			status, body, location := requestOperationsPage(t, operationsOrgPath+path, "severity=critical", func(w http.ResponseWriter, r *http.Request) bool {
				if r.Method == "POST" {
					calls.Add(1)
					assert.Equal(t, "/api/organizations/acme-hq"+path, r.URL.Path)
					if code == 500 {
						w.WriteHeader(401)
						writeJSON(w, "{")
					} else {
						w.WriteHeader(code)
						writeJSON(w, "{}")
					}
					return true
				}
				if strings.HasSuffix(r.URL.Path, "/notifications") {
					assert.Equal(t, "critical", r.URL.Query().Get("severity"))
					writeJSON(w, `{"notifications":[]}`)
					return true
				}
				return false
			})
			require.EqualValues(t, 1, calls.Load())
			if code == 401 {
				require.Equal(t, 303, status)
				require.Contains(t, location, "/auth/login")
				continue
			}
			require.Equal(t, code, status)
			require.Contains(t, body, "Notification could not be updated.")
		}
	}
}

func TestSlackConnectionActionsAndOAuthFeedback(t *testing.T) {
	t.Parallel()
	const path = operationsOrgPath + "/alerts/connections"
	for _, action := range []string{"connect", "disconnect"} {
		var calls atomic.Int32
		status, body, location := requestOperationsPage(t, path+"/ops/"+action, "submit=true", func(w http.ResponseWriter, r *http.Request) bool {
			if r.Method == "GET" {
				return false
			}
			assert.Equal(t, "POST", r.Method)
			assert.Equal(t, "/api/organizations/acme-hq/notification-connections/ops/"+action, r.URL.Path)
			calls.Add(1)
			if action == "connect" {
				w.WriteHeader(201)
				writeJSON(w, `{"authorization_url":"https://provider.example/setup"}`)
			} else {
				writeJSON(w, `{"slug":"ops","status":"disconnected"}`)
			}
			return true
		})
		require.EqualValues(t, 1, calls.Load())
		if action == "connect" {
			require.Equal(t, 303, status)
			require.Equal(t, "https://provider.example/setup", location)
		} else {
			require.Equal(t, 200, status)
			require.Contains(t, body, "Connection disconnected in Braidplane.")
		}
	}
	for result, msg := range map[string]string{"denied": "Slack installation was canceled.", "expired": "Slack setup expired.", "error": "Slack could not be connected."} {
		status, body, _ := requestOperationsPage(t, path+"?provider_oauth="+result, "", rejectOperationsPageWrites(t))
		require.Equal(t, 200, status)
		require.Contains(t, body, msg)
	}
}

func TestRunDetailPreservesEvidenceWhenRelatedDataIsUnavailable(t *testing.T) {
	t.Parallel()
	for _, section := range []string{"connected", "completion"} {
		var calls atomic.Int32
		status, body, _ := requestOperationsPage(t, operationsProjectPath+"/runs/run-1?section="+section, "", func(w http.ResponseWriter, r *http.Request) bool {
			if strings.HasSuffix(r.URL.Path, "/runs/run-1") {
				writeJSON(w, `{"metadata":{"run_slug":"run-1","pipeline_slug":"ledger","status":"failed","environment_slug":"prod"}}`)
				return true
			}
			if strings.HasSuffix(r.URL.Path, "/run-1/"+section) {
				calls.Add(1)
				w.WriteHeader(403)
				writeJSON(w, "{}")
				return true
			}
			return false
		})
		require.EqualValues(t, 1, calls.Load())
		require.Equal(t, 200, status)
		require.Contains(t, body, "ledger")
		if section == "connected" {
			require.Contains(t, body, "Connected evidence could not be loaded")
		} else {
			require.Contains(t, body, "Completion evidence is unavailable")
		}
	}
	router := newOperationsPageTestRouter(t, func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/pipeline-triggers"):
			w.WriteHeader(403)
			writeJSON(w, "{}")
		case strings.HasSuffix(r.URL.Path, "/broken/completion"):
			writeJSON(w, "{")
		default:
			writeJSON(w, "{}")
		}
	})
	completion := router.loadPipelineRunCompletion(t.Context(), "", "acme-hq", "ops", "prod", "run-1", "ledger")
	require.NotNil(t, completion.Evidence)
	require.False(t, completion.CurrentSubscriptionsLoaded)
	require.Empty(t, completion.CurrentSubscriptions)
	broken := router.loadPipelineRunCompletion(t.Context(), "", "acme-hq", "ops", "prod", "broken", "ledger")
	require.Contains(t, broken.ErrorSummary, "could not be loaded")
	connected := router.loadConnectedRuns(t.Context(), "", "acme-hq", "ops", "prod", "run-1")
	require.NotNil(t, connected.Connected)
	invalid := router.loadPipelineRunSelectedDetail(t.Context(), "", "acme-hq", "ops", "prod", "Bad!")
	require.Equal(t, "Run details are unavailable.", invalid.ErrorSummary)
}

func TestRunAndScheduleLinksPreserveRuntimeSelection(t *testing.T) {
	t.Parallel()
	for _, build := range []func(string, string) string{appendRunsEnvironmentQuery, appendSchedulesEnvironmentQuery} {
		require.Equal(t, "/%zz", build("/%zz", "prod"))
		require.Equal(t, "/list", build("/list", ""))
		require.Equal(t, "/list?environment_slug=prod&tab=history", build("/list?tab=history&environment_slug=dev", "prod"))
	}
	require.Equal(t, "/runs?x=%zz", appendRunsEnvironmentQuery("/runs?x=%zz", "prod"))
	for _, tc := range []struct {
		query, want string
		invalid     bool
	}{{"", "", false}, {"?environment_slug=Bad!", "", true}, {"?target_environment_slug=prod", "prod", false}} {
		app := fiber.New()
		app.Get("/", func(c fiber.Ctx) error {
			value, err := optionalRuntimeEnvironmentSlug(c)
			assert.Equal(t, tc.invalid, err != nil)
			assert.Equal(t, tc.want, value)
			_, err = requiredRuntimeEnvironmentSlug(c)
			assert.Equal(t, tc.want == "", err != nil)
			return c.SendStatus(200)
		})
		resp, err := app.Test(httptest.NewRequestWithContext(t.Context(), "GET", "/"+tc.query, nil))
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		require.Equal(t, 200, resp.StatusCode)
	}
}

func TestRunRecencyRejectsOverflowAndRedirectsExpiredSessions(t *testing.T) {
	t.Parallel()
	const path = operationsProjectPath + "/pipelines/ledger/environments/prod/recency"
	for _, tc := range []struct {
		name, age      string
		expectedWrites int32
	}{
		{"overflow", "9223372037", 0}, {"expired update", "3600", 1}, {"expired read", "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			form := ""
			if tc.age != "" {
				form = "expected_revision=1&enabled=true&maximum_age_seconds=" + tc.age
			}
			var writes atomic.Int32
			status, body, location := requestOperationsPage(t, path, form, func(w http.ResponseWriter, r *http.Request) bool {
				if !strings.HasSuffix(r.URL.Path, "/successful-run-recency") {
					return false
				}
				if r.Method == "PUT" {
					writes.Add(1)
				}
				if tc.name != "overflow" {
					w.WriteHeader(401)
				}
				writeJSON(w, "{}")
				return true
			})
			require.Equal(t, tc.expectedWrites, writes.Load())
			if tc.name == "overflow" {
				require.Equal(t, 400, status)
				require.Contains(t, body, "Enter a positive whole-second maximum age")
			} else {
				require.Equal(t, 303, status)
				require.Contains(t, location, "/auth/login")
			}
		})
	}
}

func TestAlertDestinationsDiscardPartialListOnRepeatedCursor(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	router := newOperationsPageTestRouter(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) > 2 {
			t.Error("pagination did not stop")
			w.WriteHeader(500)
			return
		}
		writeJSON(w, `{"alert_destinations":[{"slug":"pager"}],"has_more":true,"next_cursor":"loop"}`)
	})
	destinations, status, _, err := router.listAlertDestinationsViaAPI(t.Context(), "", "acme-hq")
	require.Error(t, err)
	require.Equal(t, 502, status)
	require.Nil(t, destinations)
	require.EqualValues(t, 2, calls.Load())
}
