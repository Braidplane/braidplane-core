package frontend

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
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

const (
	operationsOrgPath     = "/orgs/acme-hq"
	operationsProjectPath = operationsOrgPath + "/projects/ops"
)

func requestOperationsPage(t *testing.T, path, form string, intercept func(http.ResponseWriter, *http.Request) bool) (int, string, string) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if intercept(w, r) || handleAlertsCommonTestAPI(w, r, "admin") {
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(server.Close)
	store := session.NewStore()
	router, err := newHandlerTestRouter(server.URL, slog.New(slog.DiscardHandler), store)
	require.NoError(t, err)
	app := fiber.New()
	registerTestSessionRoute(app, store)
	router.RegisterRoutes(app, CommunityPresentation{})
	method := http.MethodGet
	if form != "" {
		method = http.MethodPost
	}
	req := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(form))
	if form != "" {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	req.Header.Set("Cookie", getAuthenticatedSessionCookie(t, app))
	addCSRFToken(t, app, req)
	resp, err := app.Test(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, string(body), resp.Header.Get("Location")
}

func TestAlertFormsRejectInvalidPolicyAndUnconfirmedDeletion(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ field, value, want string }{
		{"name", "", "policy name is required"},
		{"scope", "bad", "policy scope is invalid"},
		{"project_slug", "Bad", "project slug must"},
		{"environment_slug", "Bad", "environment slug must"},
		{"notification_type", "bad", "notification type is invalid"},
		{"severity", "bad", "severity is invalid"},
		{"lifecycle_state", "bad", "lifecycle state is invalid"},
		{"source_kind", "bad", "source kind is invalid"},
		{"source_action", "bad", "source action is invalid"},
		{"source_action", "create", "choose a source kind before choosing"},
		{"source_ref", "ledger", "choose a source kind before entering"},
		{"destination_slug", "", "choose at least one alert destination"},
	} {
		t.Run(tc.field+"/"+tc.value, func(t *testing.T) {
			form := url.Values{"name": {"Ops"}, "destination_slug": {"ops-email"}}
			form.Set(tc.field, tc.value)
			status, html, _ := requestOperationsPage(t, operationsOrgPath+"/alerts/policies", form.Encode(), rejectOperationsPageWrites(t))
			require.Equal(t, 400, status)
			assert.Contains(t, html, tc.want)
		})
	}
	status, html, _ := requestOperationsPage(t, operationsOrgPath+"/alerts/destinations/ops-email/delete", "destination_confirmation=other", rejectOperationsPageWrites(t))
	require.Equal(t, 400, status)
	require.Contains(t, html, "type the destination slug")
}

func rejectOperationsPageWrites(t *testing.T) func(http.ResponseWriter, *http.Request) bool {
	return func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method == http.MethodGet {
			return false
		}
		t.Errorf("unexpected mutation %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusTeapot)
		return true
	}
}

func TestAlertDeliverySummaryAndSlackDestinationBinding(t *testing.T) {
	t.Parallel()
	require.Equal(t, "Alert destination test accepted.", alertDestinationTestSuccessSummary(nil))
	require.Equal(t, "Alert destination test accepted for 1 recipient and 1 delivery job.", alertDestinationTestSuccessSummary(&api.AlertDestinationTestResponse{RecipientCount: 1, EnqueuedJobs: []api.AlertDestinationTestJob{{}}}))
	form := views.AlertDestinationFormData{Name: "Pager", Type: "slack"}
	_, msg, field := alertDestinationPayloadFieldsFromForm(form)
	require.Equal(t, "connection_slug", field)
	require.Contains(t, msg, "select a managed Slack connection")
	form.ConnectionSlug = "ops-chat"
	payload, msg := alertCreateDestinationPayloadFromForm(form)
	require.Empty(t, msg)
	require.JSONEq(t, `{"connection_slug":"ops-chat"}`, string(mustMarshalAlertDestinationConfig(t, payload.NonSecretConfig)))
}

func TestAlertMutationFailuresRedirectOrRenderFeedback(t *testing.T) {
	t.Parallel()
	const policy = "name=Ops&destination_slug=ops-email"
	const email = "name=Ops&to=ops%40example.com"
	for _, tc := range []struct{ route, form, want string }{
		{"destinations", email, "Alert destination could not be created."},
		{"destinations/ops-email/update", email, "Alert destination could not be updated."},
		{"destinations/ops-email/test", "test=1", "Alert destination test could not be accepted."},
		{"destinations/ops-email/delete", "destination_confirmation=ops-email", "Alert destination could not be deleted."},
		{"policies", policy, "Alert policy could not be created."},
		{"policies/critical-pipeline-failures/update", policy, "Alert policy could not be updated."},
		{"policies/critical-pipeline-failures/delete", "policy_confirmation=critical-pipeline-failures", "Alert policy could not be deleted."},
		{"connections", "provider=slack&name=Ops", "Connection could not be created."},
		{"connections/chat/connect", "provider=slack", "Provider setup could not be started."},
		{"connections/chat/disconnect", "provider=slack", "Connection could not be disconnected."},
	} {
		t.Run(tc.route, func(t *testing.T) {
			for _, failure := range []struct {
				code int
				body string
			}{{401, "{}"}, {503, "{}"}, {401, "{"}} {
				var calls atomic.Int32
				status, html, location := requestOperationsPage(t, operationsOrgPath+"/alerts/"+tc.route, tc.form, func(w http.ResponseWriter, r *http.Request) bool {
					if r.Method == "GET" {
						return false
					}
					calls.Add(1)
					w.WriteHeader(failure.code)
					writeJSON(w, failure.body)
					return true
				})
				require.EqualValues(t, 1, calls.Load())
				if failure.code == 401 && failure.body == "{}" {
					require.Equal(t, 303, status)
					require.Contains(t, location, "/auth/login")
				} else {
					if failure.body == "{" {
						if strings.HasPrefix(tc.route, "connections") {
							require.Equal(t, 503, status)
						} else {
							require.Equal(t, 500, status)
						}
					} else {
						require.Equal(t, failure.code, status)
					}
					require.Contains(t, html, tc.want)
				}
			}
		})
	}
}

func mustMarshalAlertDestinationConfig(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return b
}

func TestTriggerDetailDistinguishesDeploymentDeliveryAndFireHistory(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"completion", "webhook", "schedule"} {
		t.Run(kind, func(t *testing.T) {
			for _, code := range []int{200, 404, 503} {
				for _, direction := range []string{"prev", "next"} {
					router := newOperationsPageTestRouter(t, func(w http.ResponseWriter, r *http.Request) {
						if strings.HasSuffix(r.URL.Path, "/pipeline-triggers/ledger") {
							writeJSON(w, `{"slug":"ledger","pipeline_slug":"sync","type":"`+kind+`"}`)
							return
						}
						if kind != "completion" {
							assert.Equal(t, direction, r.URL.Query().Get("direction"))
							assert.Equal(t, "page+2", r.URL.Query().Get("cursor"))
						}
						w.WriteHeader(code)
						writeJSON(w, `{"deliveries":[],"schedule_fires":[],"upcoming_preflights":[],"has_more":true,"next_cursor":"later","prev_cursor":"earlier"}`)
					})
					d := router.loadPipelineScheduleSelectedDetail(t.Context(), "", "acme-hq", "ops", "prod", "ledger", "page+2", direction, 10)
					require.NotNil(t, d.Trigger)
					switch kind {
					case "completion":
						switch code {
						case 200:
							require.NotNil(t, d.CompletionPreview)
						case 404:
							require.Contains(t, d.CompletionPreviewError, "No current deployment")
						default:
							require.Contains(t, d.CompletionPreviewError, "preview is unavailable")
						}
					case "webhook":
						if code == 200 {
							require.True(t, d.DeliveriesHasMore)
							require.Equal(t, "later", d.DeliveriesNextCursor)
							require.Equal(t, "earlier", d.DeliveriesPrevCursor)
						} else {
							require.True(t, d.DeliveryHistoryUnavailable)
							require.Equal(t, "Webhook delivery history is unavailable.", d.DeliveryHistoryErrorSummary)
						}
					case "schedule":
						if code == 200 {
							require.Equal(t, "later", d.FiresNextCursor)
							require.Equal(t, "earlier", d.FiresPrevCursor)
							require.NotNil(t, d.UpcomingPreflights)
						} else {
							require.True(t, d.FireHistoryUnavailable)
						}
					}
				}
			}
		})
	}
	d := (&Router{}).loadPipelineScheduleSelectedDetail(t.Context(), "", "acme-hq", "ops", "prod", "Bad slug", "", "", 10)
	require.True(t, d.ErrorDetailsSanitized)
	require.Contains(t, d.ErrorDetails, "invalid")
}

func TestWebhookReplayReturnsToHistoryWithOutcome(t *testing.T) {
	t.Parallel()
	const target = operationsProjectPath + "/schedules/ledger"
	for _, tc := range []struct {
		code           int
		body, key, msg string
	}{
		{200, "{}", "delivery_success", "Webhook delivery replay queued."},
		{401, "{}", "", ""},
		{503, "{}", "delivery_error", "Webhook delivery replay is unavailable."},
		{200, "{", "delivery_error", "Webhook delivery replay failed."},
	} {
		var calls atomic.Int32
		status, _, location := requestOperationsPage(t, target+"/deliveries/evt-1/replay", "environment_slug=prod&list_return=page%2B1", func(w http.ResponseWriter, r *http.Request) bool {
			if r.Method != "POST" {
				return false
			}
			calls.Add(1)
			assert.Equal(t, "/api/organizations/acme-hq/projects/ops/environments/prod/pipeline-triggers/ledger/deliveries/evt-1/replay", r.URL.Path)
			w.WriteHeader(tc.code)
			writeJSON(w, tc.body)
			return true
		})
		require.EqualValues(t, 1, calls.Load())
		require.Equal(t, 303, status)
		u, err := url.Parse(location)
		require.NoError(t, err)
		if tc.code == 401 {
			require.Equal(t, "/auth/login", u.Path)
			continue
		}
		require.Equal(t, target, u.Path)
		require.Equal(t, url.Values{"list_return": {"page+1"}, "section": {"history"}, "environment_slug": {"prod"}, tc.key: {tc.msg}}, u.Query())
	}
}

func TestRuntimePagesDistinguishEmptyTargetsFromExpiredSessions(t *testing.T) {
	t.Parallel()
	for route, msg := range map[string]string{
		"/runs":           "Select a project runtime target before viewing pipeline runs.",
		"/runs/ledger":    "Select a project runtime target before viewing run details.",
		"/schedules":      "Select a runtime environment before viewing pipeline schedules.",
		"/proof-receipts": "Select an enabled project environment to view Proof receipt history.",
	} {
		t.Run(route, func(t *testing.T) {
			for _, code := range []int{200, 401} {
				status, html, location := requestOperationsPage(t, operationsProjectPath+route, "", func(w http.ResponseWriter, r *http.Request) bool {
					if !strings.HasSuffix(r.URL.Path, "/environments") {
						return false
					}
					w.WriteHeader(code)
					writeJSON(w, `{"project_environments":[]}`)
					return true
				})
				if code == 401 {
					require.Equal(t, 303, status)
					require.Contains(t, location, "/auth/login")
				} else {
					require.Equal(t, 400, status)
					require.Contains(t, html, msg)
				}
			}
		})
	}
}

func TestRunProgressPollRestartsAfterRejectedCursor(t *testing.T) {
	t.Parallel()
	var polls atomic.Int32
	status, html, _ := requestOperationsPage(t, operationsProjectPath+"/runs/ledger?environment_slug=prod&progress_poll=1&progress_revision=3&progress_events=7&progress_status=running", "", func(w http.ResponseWriter, r *http.Request) bool {
		if !strings.HasSuffix(r.URL.Path, "/ledger/progress") {
			return false
		}
		if polls.Add(1) == 1 {
			assert.Equal(t, "7", r.URL.Query().Get("after_event"))
			w.WriteHeader(400)
			writeJSON(w, "{}")
		} else {
			assert.Equal(t, "0", r.URL.Query().Get("after_event"))
			writeJSON(w, `{"revision":3,"event_count":7,"metadata":{"status":"running"}}`)
		}
		return true
	})
	require.EqualValues(t, 2, polls.Load())
	require.Equal(t, 200, status)
	require.Contains(t, html, `id="run-progress-live"`)
	require.Contains(t, html, "progress_poll=1")
	require.NotContains(t, html, "<html")
}

func TestOperationalPagesHandleForbiddenAndExpiredSessions(t *testing.T) {
	t.Parallel()
	const runtime = "/projects/ops/environments/prod"
	const review = runtime + "/proof-observation-reviews/review"
	for _, tc := range []struct{ route, endpoint, form, message string }{
		{"/projects/ops/runs", runtime + "/runs", "", "Something went wrong while loading pipeline runs."},
		{"/projects/ops/runs/ledger", runtime + "/runs/ledger", "", "Something went wrong while loading run details."},
		{"/projects/ops/runs/ledger?progress_poll=1", runtime + "/runs/ledger/progress", "", "Progress unavailable"},
		{"/projects/ops/schedules", runtime + "/pipeline-triggers", "", "Something went wrong while loading pipeline schedules."},
		{"/projects/ops/proof-receipts", runtime + "/proof-receipts", "", "Proof receipt history is unavailable."},
		{runtime + "/proof-receipts/receipt", runtime + "/proof-receipts/receipt", "", "Proof receipt is unavailable."},
		{review, review, "", "This review is unavailable."},
		{review, review, "confirm=true", "This observation could not be confirmed."},
		{"/data-sources/ledger/proof", "/data-sources/ledger/proof", "", "You do not have permission to view this Proof configuration."},
		{"/data-sources/ledger/proof", "/data-sources/ledger/proof", "enabled=true", "You do not have permission to view this Proof configuration."},
		{"/events", "/events", "", "Something went wrong while loading activity."},
		{"/events?event_class=security_audit", "/security-audit-events", "", "Something went wrong while loading activity."},
		{"/events/export", "/security-audit-events/export", "", "{}"},
		{"/notifications", "/notifications", "", "Something went wrong while loading notifications."},
		{"/alerts/connections", "/notification-connections", "", "Notification connections could not be loaded."},
	} {
		t.Run(tc.route, func(t *testing.T) {
			for _, code := range []int{401, 403} {
				var calls atomic.Int32
				status, html, location := requestOperationsPage(t, operationsOrgPath+tc.route, tc.form, func(w http.ResponseWriter, r *http.Request) bool {
					if r.URL.Path != "/api/organizations/acme-hq"+tc.endpoint {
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
				require.Equal(t, 403, status)
				require.Contains(t, html, tc.message)
			}
		})
	}
}

func TestActivityRunAndNotificationFiltersSurvivePagination(t *testing.T) {
	t.Parallel()
	const filters = "actor_type=user&actor_slug=alice&entity_type=pipeline&entity_slug=ledger&action=update"
	for _, tc := range []struct{ route, endpoint, query, body string }{
		{"/events", "/events", filters, `"events":[]`},
		{"/events", "/security-audit-events", filters + "&event_class=security_audit", `"events":[]`},
		{"/projects/ops/runs", "/runs", "mode=backfill&backfill_series_slug=batch", `"runs":[{"run_slug":"run-2","pipeline_slug":"ledger","status":"failed"}]`},
		{"/notifications", "/notifications", "severity=critical", `"notifications":[]`},
	} {
		t.Run(tc.endpoint, func(t *testing.T) {
			for _, direction := range []string{"prev", "next"} {
				query := tc.query + "&cursor=page2&direction=" + direction
				expected, err := url.ParseQuery(query)
				require.NoError(t, err)
				expected.Del("event_class")
				expected.Set("limit", "20")
				var calls atomic.Int32
				status, html, _ := requestOperationsPage(t, operationsOrgPath+tc.route+"?"+query, "", func(w http.ResponseWriter, r *http.Request) bool {
					if !strings.HasSuffix(r.URL.Path, tc.endpoint) {
						return false
					}
					calls.Add(1)
					assert.Equal(t, expected, r.URL.Query())
					writeJSON(w, `{`+tc.body+`,"has_more":true,"next_cursor":"page3","prev_cursor":"page1"}`)
					return true
				})
				require.EqualValues(t, 1, calls.Load())
				require.Equal(t, 200, status)
				require.Contains(t, html, "page1")
				require.Contains(t, html, "page3")
			}
		})
	}
	for _, key := range []string{"occurred_from", "occurred_before"} {
		status, body, _ := requestOperationsPage(t, operationsOrgPath+"/events/export?"+key+"=yesterday", "", func(w http.ResponseWriter, r *http.Request) bool {
			assert.NotContains(t, r.URL.Path, "security-audit-events")
			return false
		})
		require.Equal(t, 400, status)
		require.Contains(t, body, "RFC 3339")
	}
}

func TestDashboardEmptyScopeMessagesAndMissingBindingLimit(t *testing.T) {
	t.Parallel()
	router := &Router{}
	var data views.DashboardData
	shell, expired := router.loadDashboardProjectScope(t.Context(), "", nil, views.AuthenticatedShellData{}, &data)
	require.False(t, expired)
	require.False(t, router.loadDashboardInventoryData(t.Context(), "", shell, &data))
	require.Equal(t, "No active organization is selected.", data.ProjectScope.Message)
	require.Equal(t, data.ProjectScope.Message, data.DataSourceReadiness.Message)
	require.Equal(t, data.ProjectScope.Message, data.QueryInventory.Message)
	shell.ActiveOrganizationSlug = "acme-hq"
	shell.ActiveProjectSlug = "ops"
	require.False(t, router.loadDashboardRunData(t.Context(), "", shell, &data))
	require.False(t, router.loadDashboardContractData(t.Context(), "", shell, &data))
	require.Equal(t, dashboardNoRuntimeTargetMessage, data.RecentRuns.Message)
	require.Equal(t, dashboardNoRuntimeTargetMessage, data.IncidentQueue.Message)
	require.Equal(t, dashboardNoRuntimeTargetMessage, data.ContractChecks.Message)
	shell.ActiveEnvironmentSlug = "prod"
	checks := dashboardContractChecks(shell, make([]api.DataSourceRef, dashboardIssueLimit+2), nil)
	require.Len(t, checks.Issues, dashboardIssueLimit)
	require.Equal(t, 2, checks.HiddenIssueCount)
	require.Equal(t, "missing binding in prod", checks.Issues[0].Detail)
}
