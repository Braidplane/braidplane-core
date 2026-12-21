package http

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

const (
	pipelineRequestProjectPath     = "/organizations/acme/projects/etl"
	pipelineRequestEnvironmentPath = pipelineRequestProjectPath + "/environments/dev"
)

func sendPipelineHandlerRequest(t *testing.T, cfg testServerConfig, route string, body any) *http.Response {
	t.Helper()
	method, path, ok := strings.Cut(route, " ")
	require.True(t, ok)
	app, store := newTestApp(t, cfg)
	return authenticatedRequest(t, app, store, "alice", jsonRequest(t, method, path, body))
}

func requirePipelineValidationPrefix(t *testing.T, resp *http.Response, prefix string) {
	t.Helper()
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	problem := parseResponse[apierror.ErrorResponse](t, resp).Error
	require.NotNil(t, problem)
	require.Equal(t, apierror.CodeValidationFailed, problem.Code)
	require.True(t, strings.HasPrefix(problem.Message, prefix), "got %q, want prefix %q", problem.Message, prefix)
}

// Invalid path parameters must stop the handler before a permission lookup.
func TestPipelinePathsRejectInvalidSlugsBeforeAuthorization(t *testing.T) {
	for _, group := range []struct {
		base, message string
		routes        []string
	}{
		{"/organizations/bad_id", "Invalid organization slug", []string{"POST /pipeline-spec:format", "GET /pipeline-operational-capabilities"}},
		{"/organizations/acme/projects/bad_id", "Invalid project slug", []string{
			"GET /pipelines", "GET /pipelines/orders", "PUT /pipelines/orders", "POST /pipelines:reconcile",
			"GET /pipelines/orders/draft", "PUT /pipelines/orders/draft", "DELETE /pipelines/orders/draft",
			"POST /pipelines/orders/draft:publish", "POST /pipelines/orders/draft:refresh-proposal",
			"GET /pipelines/orders/versions", "GET /pipelines/orders/versions/hash",
			"GET /drift-impact-reports", "GET /drift-impact-reports/report",
			"GET /pipeline-creations", "POST /pipeline-creations", "GET /pipeline-creations/proposal",
			"POST /environments/dev/pipeline-validation", "GET /environments/dev/pipeline-deployments",
		}},
		{pipelineRequestProjectPath + "/pipelines/bad_id", "Invalid pipeline slug", []string{
			"GET", "PUT", "GET /draft", "PUT /draft", "DELETE /draft", "POST /draft:publish", "POST /draft:refresh-proposal", "GET /versions", "GET /versions/hash",
		}},
		{pipelineRequestProjectPath + "/environments/bad_id", "Invalid environment slug", []string{
			"POST /pipeline-validation", "GET /pipeline-validation-results", "GET /pipeline-validation-results/record",
			"GET /pipeline-deployments", "GET /pipelines/orders/deployment",
			"GET /runs", "GET /runs/run", "GET /runs/run/trigger-retry-attempts", "GET /runs/run/completion", "GET /runs/run/connected", "GET /runs/run/progress", "GET /runs/run/recovery-review", "POST /runs/run:recover",
			"GET /pipeline-triggers", "POST /pipeline-triggers", "GET /pipeline-triggers/nightly",
		}},
		{pipelineRequestEnvironmentPath + "/pipelines/bad_id", "Invalid pipeline slug", []string{
			"POST :deploy", "POST :execute", "POST :bootstrap-checkpoints", "POST :revalidate", "POST /deployment:compare", "POST /deployment:preview",
			"GET /execution-control", "PUT /execution-control", "GET /successful-run-recency", "PUT /successful-run-recency",
		}},
		{pipelineRequestEnvironmentPath + "/runs/bad_id", "Invalid run slug", []string{"GET /completion", "GET /connected", "GET /progress", "GET /recovery-review", "GET /trigger-retry-attempts", "POST :recover"}},
		{pipelineRequestEnvironmentPath + "/pipeline-triggers/bad_id", "Invalid pipeline trigger slug", []string{
			"GET", "PUT", "DELETE", "GET /fires", "GET /deliveries", "GET /deliveries/item", "POST /deliveries/item/replay", "GET /webhook-secret/rotate", "POST /webhook-secret/rotate",
		}},
		{pipelineRequestProjectPath, "Invalid report slug", []string{"GET /drift-impact-reports/bad_id"}},
		{pipelineRequestProjectPath, "invalid pipeline creation slug", []string{"GET /pipeline-creations/bad_id"}},
		{pipelineRequestEnvironmentPath, "Invalid validation slug", []string{"GET /pipeline-validation-results/bad_id"}},
	} {
		for _, route := range group.routes {
			method, suffix, _ := strings.Cut(route, " ")
			path := method + " " + group.base + suffix
			t.Run(path, func(t *testing.T) {
				checks := 0
				cfg := testServerConfig{authService: fakeAuthService{CanFn: func(context.Context, authorization.Input) (bool, error) { checks++; return false, nil }}}
				resp := sendPipelineHandlerRequest(t, cfg, path, nil)
				defer func() { require.NoError(t, resp.Body.Close()) }()
				requirePipelineValidationPrefix(t, resp, group.message)
				require.Zero(t, checks)
			})
		}
	}
}

func TestPipelineHandlersRejectArrayBodies(t *testing.T) {
	for _, route := range []string{
		"POST /organizations/acme/pipeline-spec:format",
		"PUT " + pipelineRequestProjectPath + "/pipelines/orders", "POST " + pipelineRequestProjectPath + "/pipelines:reconcile",
		"PUT " + pipelineRequestProjectPath + "/pipelines/orders/draft", "POST " + pipelineRequestProjectPath + "/pipelines/orders/draft:publish",
		"POST " + pipelineRequestEnvironmentPath + "/pipelines/orders:deploy", "POST " + pipelineRequestEnvironmentPath + "/pipelines/orders:execute",
		"POST " + pipelineRequestEnvironmentPath + "/pipelines/orders:bootstrap-checkpoints", "POST " + pipelineRequestEnvironmentPath + "/runs/run:recover",
		"POST " + pipelineRequestEnvironmentPath + "/pipelines/orders/deployment:preview", "PUT " + pipelineRequestEnvironmentPath + "/pipelines/orders/successful-run-recency",
		"POST " + pipelineRequestEnvironmentPath + "/pipeline-triggers", "PUT " + pipelineRequestEnvironmentPath + "/pipeline-triggers/nightly",
	} {
		t.Run(route, func(t *testing.T) {
			resp := sendPipelineHandlerRequest(t, testServerConfig{}, route, []string{"unexpected array"})
			defer func() { require.NoError(t, resp.Body.Close()) }()
			require.Equal(t, http.StatusBadRequest, resp.StatusCode)
			assertErrorResponse(t, resp, apierror.InvalidRequestBody())
		})
	}
}

func TestPipelineListsRejectInvalidFilterValues(t *testing.T) {
	for _, tc := range []struct{ path, message string }{
		{pipelineRequestProjectPath + "/drift-impact-reports?limit=-1", "limit must be zero or greater"},
		{pipelineRequestProjectPath + "/drift-impact-reports?limit=2147483648", "limit must be less than or equal to 2147483647"},
		{pipelineRequestProjectPath + "/drift-impact-reports?pipeline_slug=bad_id", "Invalid pipeline slug"},
		{pipelineRequestProjectPath + "/drift-impact-reports?data_source_slug=bad_id", "Invalid data source slug"},
		{pipelineRequestProjectPath + "/drift-impact-reports?status=other", "Invalid report status"},
		{pipelineRequestProjectPath + "/drift-impact-reports?severity=other", "Invalid report severity"},
		{pipelineRequestEnvironmentPath + "/pipeline-validation-results?limit=-1", "limit must be zero or greater"},
		{pipelineRequestEnvironmentPath + "/pipeline-validation-results?pipeline_slug=bad_id", "Invalid pipeline slug"},
		{pipelineRequestEnvironmentPath + "/pipeline-triggers?pipeline_slug=bad_id", "Invalid pipeline slug"},
		{pipelineRequestEnvironmentPath + "/runs?backfill_series_slug=bad_id", "Invalid backfill series slug"},
	} {
		t.Run(tc.path, func(t *testing.T) {
			resp := sendPipelineHandlerRequest(t, testServerConfig{}, "GET "+tc.path, nil)
			defer func() { require.NoError(t, resp.Body.Close()) }()
			requirePipelineValidationPrefix(t, resp, tc.message)
		})
	}
}

func TestPipelineMutationsRejectInvalidExecutionInputs(t *testing.T) {
	const deploy = "/pipelines/orders:deploy"
	const execute = "/pipelines/orders:execute"
	const bootstrap = "/pipelines/orders:bootstrap-checkpoints"
	for _, tc := range []struct{ path, body, message string }{
		{deploy, `{"source_environment_slug":"bad_id"}`, "Invalid source environment slug"},
		{deploy, `{"proof_receipt_slug":"bad_id"}`, "Invalid proof receipt slug"},
		{deploy, `{"protected_environment_confirmation":"bad_id"}`, "Invalid protected environment confirmation"},
		{deploy, `{"additional_protected_environment_confirmations":["dev","bad_id"]}`, "Invalid additional protected environment confirmation"},
		{bootstrap, `{"request_slug":"bad_id"}`, "Invalid bootstrap request slug"},
		{bootstrap, `{"request_slug":"seed","source_seeds":{"bad_id":{}}}`, "Invalid bootstrap source step slug"},
		{bootstrap, `{"request_slug":"seed","protected_environment_confirmation":"bad_id"}`, "Invalid protected environment confirmation"},
		{"/runs/root:recover", `{"protected_environment_confirmation":"bad_id"}`, "Invalid protected environment confirmation"},
		{execute, `{"protected_environment_confirmation":"bad_id"}`, "Invalid protected environment confirmation"},
		{execute, `{"backfill":{"source_windows":{"bad_id":{}}}}`, "Invalid backfill source step slug"},
		{execute, `{"backfill":{"source_windows":{"read":{"after_run_slug":"bad_id"}}}}`, "Invalid previous run slug"},
		{execute, `{"backfill":{"source_windows":{"read":{"after_run_slug":"previous"},"second":{}}}}`, "A series requires one source."},
	} {
		t.Run(tc.message+tc.path, func(t *testing.T) {
			resp := sendPipelineHandlerRequest(t, testServerConfig{}, "POST "+pipelineRequestEnvironmentPath+tc.path, json.RawMessage(tc.body))
			defer func() { require.NoError(t, resp.Body.Close()) }()
			requirePipelineValidationPrefix(t, resp, tc.message)
		})
	}
}

func TestPipelineWritesRejectMissingSpec(t *testing.T) {
	for _, route := range []string{
		"PUT " + pipelineRequestProjectPath + "/pipelines/orders",
		"PUT " + pipelineRequestProjectPath + "/pipelines/orders/draft",
		"POST /organizations/acme/projects/default/environments/dev/pipeline-validation",
	} {
		t.Run(route, func(t *testing.T) {
			cfg := testServerConfig{projectsService: existingPipelineValidationProjectService(t)}
			resp := sendPipelineHandlerRequest(t, cfg, route, map[string]any{})
			defer func() { require.NoError(t, resp.Body.Close()) }()
			require.Equal(t, http.StatusBadRequest, resp.StatusCode)
			invalid := xerror.InvalidInput(xerror.Pipeline)
			assertErrorResponse(t, resp, apierror.New(http.StatusBadRequest, invalid.Code(), invalid.Message()))
		})
	}
}
