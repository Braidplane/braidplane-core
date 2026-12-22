package metrics

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gofiber/fiber/v3"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestProcessRecordingRestoresQueryAndClientSeries(t *testing.T) { // Changes the process meter.
	meter, err := New(Config{Enabled: true})
	require.NoError(t, err)
	t.Cleanup(SetProcessMeter(meter))
	record := func() {
		RecordQueryExecution(QueryExecutionMetric{DataSourceType: " SQL ", Duration: 250 * time.Millisecond})
		RecordQueryLimitHit(QueryLimitHitMetric{DataSourceType: "sql"})
		RecordHTTPClient(HTTPClientMetric{Method: "get", StatusCode: 200, Duration: 125 * time.Millisecond})
	}
	record()
	t.Run("disabled", func(t *testing.T) {
		disabled, err := New(Config{})
		require.NoError(t, err)
		t.Cleanup(SetProcessMeter(disabled))
		record()
		disabled.beginHTTPClientRequest("worker", "GET", "api")()
		families, err := disabled.registry.Gather()
		require.NoError(t, err)
		for _, family := range families {
			require.NotContains(t, family.GetName(), "query_")
			require.NotContains(t, family.GetName(), "http_client_")
		}
	})
	record()
	meter.RecordConnectorConcurrency("private-scope", -1, 3)
	body := scrapeMetrics(t, meter)
	const query = `{data_source_type="sql",deployment_environment="local",error_type="none",outcome="unknown",service_name="braidplane"}`
	require.Contains(t, body, "braidplane_query_execution_total"+query+" 2\n")
	require.Contains(t, body, "braidplane_query_execution_duration_seconds_sum"+query+" 0.5\n")
	require.Contains(t, body, `braidplane_query_limit_hit_total{data_source_type="sql",deployment_environment="local",limit_type="unknown",service_name="braidplane"} 2`+"\n")
	require.Contains(t, body, `http_client_request_duration_seconds_sum{braidplane_component="unknown",deployment_environment="local",error_type="none",http_request_method="GET",http_response_status_code="200",server_address="unknown",service_name="braidplane"} 0.25`+"\n")
	require.Contains(t, body, `braidplane_connector_concurrency_current{deployment_environment="local",scope="unknown",service_name="braidplane",state="active"} 0`+"\n")
	require.Contains(t, body, `braidplane_connector_concurrency_current{deployment_environment="local",scope="unknown",service_name="braidplane",state="queued"} 3`+"\n")
}

func TestServerRecordingClassifiesFailuresWithoutErrorDetails(t *testing.T) {
	t.Parallel()
	meter, err := New(Config{Enabled: true})
	require.NoError(t, err)
	app := fiber.New()
	app.Use(meter.HTTPMiddleware())
	app.Get("/api", func(fiber.Ctx) error { return &apierror.Error{HTTPStatus: 409, Code: "conflict"} })
	app.Get("/app", func(fiber.Ctx) error { return xerror.ValidationFailed() })
	app.Get("/plain", func(fiber.Ctx) error { return transportError("private detail") })
	app.Get("/status", func(c fiber.Ctx) error { return c.SendStatus(502) })
	for _, path := range []string{"/api", "/app", "/plain", "/status"} {
		resp, err := app.Test(httptest.NewRequestWithContext(t.Context(), "GET", path, nil))
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
	}
	body := scrapeMetrics(t, meter)
	for _, labels := range []string{
		`error_type="conflict",http_request_method="GET",http_response_status_code="409",http_route="/api"`,
		`error_type="VALIDATION_FAILED",http_request_method="GET",http_response_status_code="500",http_route="/app"`,
		`error_type="error",http_request_method="GET",http_response_status_code="500",http_route="/plain"`,
		`error_type="502",http_request_method="GET",http_response_status_code="502",http_route="/status"`,
	} {
		require.Contains(t, body, `http_server_request_duration_seconds_count{deployment_environment="local",`+labels+`,service_name="braidplane"} 1`+"\n")
	}
	require.NotContains(t, body, "private detail")
}

func TestClientRecordingUsesTransportOutcome(t *testing.T) { // Changes the process meter.
	meter, err := New(Config{Enabled: true})
	require.NoError(t, err)
	t.Cleanup(SetProcessMeter(meter))
	require.Same(t, http.DefaultTransport, NewHTTPClientRoundTripper(nil, "worker", "api").(httpClientRoundTripper).base)
	req := httptest.NewRequestWithContext(t.Context(), "GET", "/jobs", nil)
	for _, failure := range []error{nil, xerror.ValidationFailed()} {
		rt := NewHTTPClientRoundTripper(roundTripFunc(func(*http.Request) (*http.Response, error) {
			if failure != nil {
				return nil, failure
			}
			return &http.Response{StatusCode: 204, Body: http.NoBody}, nil
		}), "worker", "api")
		resp, err := rt.RoundTrip(req)
		require.ErrorIs(t, err, failure)
		if resp != nil {
			require.NoError(t, resp.Body.Close())
		}
	}
	body := scrapeMetrics(t, meter)
	for _, labels := range []string{`error_type="none",http_request_method="GET",http_response_status_code="204"`, `error_type="validation_failed",http_request_method="GET",http_response_status_code="0"`} {
		require.Contains(t, body, `http_client_request_duration_seconds_count{braidplane_component="worker",deployment_environment="local",`+labels+`,server_address="api",service_name="braidplane"} 1`+"\n")
	}
}

func TestScrapeReportsConflictingSeries(t *testing.T) {
	t.Parallel()
	meter, err := New(Config{Enabled: true})
	require.NoError(t, err)
	require.Panics(t, func() {
		mustRegisterCollector(meter.registry, prometheus.NewGauge(prometheus.GaugeOpts{Name: "braidplane_target_info", Help: "incompatible"}))
	})
	meter.RegisterRiverQueueHealth(RiverQueueHealthConfig{AllowedQueues: []string{"jobs"}, Provider: func(context.Context) RiverQueueHealthSnapshot {
		return RiverQueueHealthSnapshot{RetryTotal: []RiverQueueCountMetric{{Queue: "jobs", Count: 1}, {Queue: "jobs", Count: 2}}}
	}})
	app := fiber.New()
	meter.RegisterRoutes(app)
	resp, err := app.Test(httptest.NewRequestWithContext(t.Context(), "GET", "/metrics", nil))
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, 500, resp.StatusCode)
}

type unmatchedRecordingContext struct{ fiber.Ctx }

func (unmatchedRecordingContext) Route() *fiber.Route { return nil }

func TestServerRecordingBoundsUnmatchedRoute(t *testing.T) {
	t.Parallel()
	meter, err := New(Config{Enabled: true})
	require.NoError(t, err)
	app := fiber.New()
	app.Use(func(c fiber.Ctx) error {
		return meter.HTTPMiddleware()(unmatchedRecordingContext{c})
	})
	resp, err := app.Test(httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/private-path", nil))
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusNotFound, resp.StatusCode)
	body := scrapeMetrics(t, meter)
	require.Contains(t, body, `http_route="_unknown"`)
	require.NotContains(t, body, "private-path")
}
