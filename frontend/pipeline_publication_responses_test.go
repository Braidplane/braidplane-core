package frontend

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
	"github.com/stretchr/testify/assert"
)

func TestPipelineEditingCreationProposalFailures(t *testing.T) {
	t.Parallel()
	const record = `{"slug":"creation-one","project_slug":"default","pipeline_slug":"orders","spec_hash":"recorded","status":"publish_failed","spec":{"metadata":{"name":"Retained","slug":"orders"},"steps":[]}}`
	const progress = pipelineEditingPath + "/creation-one"
	const query = "/query/acme-hq/warehouse/orders"
	const setup = "project=default&name=Orders&query_revision=2026-10-21T00:00:00Z&exec_count=42"
	for _, tc := range []struct {
		name                 string
		handler              pipelineEditingHandler
		path, form, endpoint string
		code                 int
		reply                string
		writes               int32
		status               int
		want                 string
	}{
		{"list denied", (*Router).handlePipelineCreationList, pipelineEditingPath + "?cursor=more&direction=next", "", "/pipeline-creations", 403, pipelineEditingDeniedJSON, 0, 403, "Creation proposals are unavailable"},
		{"list malformed", (*Router).handlePipelineCreationList, pipelineEditingPath, "", "/pipeline-creations", 200, "{", 0, 502, "Creation proposals could not be loaded"},
		{"list empty", (*Router).handlePipelineCreationList, pipelineEditingPath, "", "/pipeline-creations", 200, "{}", 0, 200, "Creation proposals"},
		{"progress denied", (*Router).handlePipelineCreationProgress, progress, "", "/creation-one", 403, pipelineEditingDeniedJSON, 0, 403, "progress is unavailable"},
		{"progress malformed", (*Router).handlePipelineCreationProgress, progress, "", "/creation-one", 200, "{", 0, 502, "progress could not be loaded"},
		{"progress mismatch", (*Router).handlePipelineCreationProgress, progress, "", "/creation-one", 200, "{}", 0, 502, "unexpected identity"},
		{"retry denied", (*Router).handlePipelineCreationProgress, progress, "retry=true", "/pipeline-creations", 403, pipelineEditingDeniedJSON, 1, 200, "Repository unavailable"},
		{"retry malformed", (*Router).handlePipelineCreationProgress, progress, "retry=true", "/pipeline-creations", 200, "{", 1, 200, "Retry outcome could not be loaded"},
		{"retry mismatch", (*Router).handlePipelineCreationProgress, progress, "retry=true", "/pipeline-creations", 200, strings.Replace(record, "recorded", "changed", 1), 1, 200, "unexpected proposal identity"},
		{"version malformed", (*Router).handlePipelineCreationProgress, progress, "", "/versions/recorded", 200, "{", 0, 200, "readiness could not be checked"},
		{"query missing", (*Router).handleQueryPipelineSetup, query, setup, "/queries/orders", 404, pipelineEditingDeniedJSON, 0, 404, "saved query could not be loaded"},
		{"query deleted", (*Router).handleQueryPipelineSetup, query, setup, "/queries/orders", 200, `{"deleted_at":"2026-10-21T00:00:00Z"}`, 0, 409, "Restore the saved query"},
		{"invalid project", (*Router).handleQueryPipelineSetup, query, "project=!", "", 0, "", 0, 400, "Invalid project"},
		{"project denied", (*Router).handleQueryPipelineSetup, query, setup, "/projects/default", 403, pipelineEditingDeniedJSON, 0, 422, "Project read access"},
		{"project list failed", (*Router).handleQueryPipelineSetup, query, setup, "/projects", 503, "", 0, 422, "Projects could not be loaded"},
		{"name missing", (*Router).handleQueryPipelineSetup, query, strings.Replace(setup, "Orders", "", 1), "", 0, "", 0, 422, "Pipeline name is required"},
		{"proposal malformed", (*Router).handleQueryPipelineSetup, query, setup, "/pipeline-creations", 200, "{", 1, 422, "proposal outcome could not be loaded"},
		{"proposal denied", (*Router).handleQueryPipelineSetup, query, setup, "/pipeline-creations", 403, pipelineEditingDeniedJSON, 1, 422, "Repository unavailable"},
		{"proposal mismatch", (*Router).handleQueryPipelineSetup, query, setup, "/pipeline-creations", 200, "{}", 1, 422, "unexpected identity"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			method := "GET"
			if tc.form != "" {
				method = "POST"
			}
			status, body, _ := exercisePipelineEditingHandler(t, tc.handler, method, tc.path, tc.form, tc.writes, func(w http.ResponseWriter, r *http.Request) {
				if tc.endpoint != "" && strings.HasSuffix(r.URL.Path, tc.endpoint) {
					if r.Method != "GET" {
						assert.Equal(t, pipelineEditingProjectAPIPath+"/pipeline-creations", r.URL.Path)
						var spec api.PipelineSpec
						assert.NoError(t, json.NewDecoder(r.Body).Decode(&spec))
						assert.Equal(t, "orders", spec.Metadata.Slug)
						if tc.path == progress {
							assert.Equal(t, "Retained", spec.Metadata.Name)
						}
					}
					writePipelineEditingReply(w, tc.code, tc.reply)
					return
				}
				if handleTestBuilderProjectRuntimeContext(w, r) {
					return
				}
				switch r.URL.Path {
				case pipelineEditingProjectAPIPath + "/pipeline-creations/creation-one":
					writeJSON(w, record)
				case "/api/organizations/acme-hq/data-sources/warehouse/queries/orders":
					writeJSON(w, firstPipelineQuery)
				case pipelineEditingProjectAPIPath:
					writeJSON(w, `{"slug":"default","pipeline_backend":{"pipeline_dir":"pipelines"}}`)
				default:
					http.NotFound(w, r)
				}
			})
			assert.Equal(t, tc.status, status)
			assert.Contains(t, body, tc.want)
		})
	}
}

func TestPipelineEditingGitSyncPreviewFailures(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, action  string
		project, code int
		reply         string
		status        int
		want          string
	}{
		{"expired project", "preview", 401, 0, pipelineEditingDeniedJSON, 303, "login"},
		{"project unavailable", "preview", 503, 0, "", 200, "Git configuration is unavailable"},
		{"unknown action", "other", 200, 0, "", 400, "Bad Request"},
		{"expired preview", "preview", 200, 401, pipelineEditingDeniedJSON, 303, "login"},
		{"malformed preview", "preview", 200, 200, "{", 200, "outcome could not be confirmed"},
		{"preview denied", "preview", 200, 403, pipelineEditingDeniedJSON, 200, "Repository unavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var writes int32
			if tc.code != 0 {
				writes++
			}
			status, body, location := exercisePipelineEditingHandler(t, (*Router).handlePipelineSync, "POST", pipelineEditingPath, "action="+tc.action, writes, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case pipelineEditingProjectAPIPath:
					if tc.project != 200 {
						writePipelineEditingReply(w, tc.project, tc.reply)
						return
					}
					writeJSON(w, `{"slug":"default","pipeline_backend":{"pipeline_dir":"pipelines"}}`)
				case pipelineEditingProjectAPIPath + "/pipelines:reconcile":
					var req api.PipelineReconcileRequest
					assert.NoError(t, json.NewDecoder(r.Body).Decode(&req))
					assert.Equal(t, new(true), req.DryRun)
					writePipelineEditingReply(w, tc.code, tc.reply)
				default:
					http.NotFound(w, r)
				}
			})
			assert.Equal(t, tc.status, status)
			assertPipelineEditingResponse(t, status, body, location, tc.want)
		})
	}
}

func TestPipelineEditingDeploymentReviewFailures(t *testing.T) {
	t.Parallel()
	const target = "spec_hash=version&environment_slug=dev"
	const confirm = target + "&expected_revision=1&preview_digest=preview&expected_current_spec_hash=old"
	const compile = target + "&action=compile"
	const plan = target + "&compiled_plan_digest=plan"
	for _, tc := range []struct {
		name, form, endpoint string
		code                 int
		reply                string
		writes               int32
		status               int
		want                 string
	}{
		{"missing version", "action=compile", "", 0, "", 0, 400, "Select an immutable version"},
		{"expired version", target, "/versions/version", 401, pipelineEditingDeniedJSON, 0, 303, "login"},
		{"unknown version", target, "/versions/version", 503, "", 0, 200, "selected pipeline version is unavailable"},
		{"expired environments", target, "/environments", 401, pipelineEditingDeniedJSON, 0, 303, "login"},
		{"expired pointer", target, "/deployment", 401, pipelineEditingDeniedJSON, 0, 303, "login"},
		{"stale pointer", confirm, "/deployment", 200, `{"current_version_spec_hash":"changed","revision":2}`, 0, 200, "Deployment changed since"},
		{"expired deploy", confirm, ":deploy", 401, pipelineEditingDeniedJSON, 1, 303, "login"},
		{"malformed deploy", confirm, ":deploy", 200, "{", 1, 200, "Deployment outcome could not be confirmed"},
		{"expired compile", compile, "/compiled-plans", 401, pipelineEditingDeniedJSON, 1, 303, "login"},
		{"malformed compile", compile, "/compiled-plans", 200, "{", 1, 200, "Compilation outcome could not be confirmed"},
		{"two plans", plan + "&resolution_digest=other", "", 0, "", 0, 200, "one at a time"},
		{"expired plan", plan, "/compiled-plans/plan", 401, pipelineEditingDeniedJSON, 0, 303, "login"},
		{"missing plan", plan, "/compiled-plans/plan", 404, pipelineEditingDeniedJSON, 0, 200, "Repository unavailable"},
		{"malformed plan", plan, "/compiled-plans/plan", 200, "{", 0, 200, "Retained compiled plan is unavailable"},
		{"wrong plan", plan, "/compiled-plans/plan", 200, `{"spec_hash":"different","digest":"plan","status":"available"}`, 0, 200, "different immutable version"},
		{"expired preview", "", "/deployment:preview", 401, pipelineEditingDeniedJSON, 1, 303, "login"},
		{"malformed preview", "", "/deployment:preview", 200, "{", 1, 200, "Deployment target preview is unavailable"},
		{"failed preview", "", "/deployment:preview", 403, `{"error":{"message":"Denied","detailed_error":"Review target permissions"}}`, 1, 200, "Review target permissions"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path, method := pipelineEditingPath, "POST"
			if tc.form == "" {
				path += "?" + target
				method = "GET"
			}
			status, body, location := exercisePipelineEditingHandler(t, (*Router).handlePipelineDeploy, method, path, tc.form, tc.writes, func(w http.ResponseWriter, r *http.Request) {
				if tc.endpoint != "" && strings.HasSuffix(r.URL.Path, tc.endpoint) {
					writePipelineEditingReply(w, tc.code, tc.reply)
					return
				}
				if handleTestBuilderProjectRuntimeContext(w, r) {
					return
				}
				switch {
				case r.URL.Path == pipelineEditingPipelineAPIPath+"/versions/version":
					writeJSON(w, `{"spec_hash":"version","pipeline_slug":"acme-users-sync"}`)
				case strings.HasSuffix(r.URL.Path, "/deployment"):
					writeJSON(w, `{"current_version_spec_hash":"old","revision":1}`)
				default:
					http.NotFound(w, r)
				}
			})
			assert.Equal(t, tc.status, status)
			assertPipelineEditingResponse(t, status, body, location, tc.want)
		})
	}
}

func TestPipelineEditingRuntimeTargetActionFailures(t *testing.T) {
	t.Parallel()
	const pause = "expected_revision=1&paused=true"
	const rotate = "rotation_etag=old"
	const digest = "?review=sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	for _, tc := range []struct {
		name                        string
		handler                     pipelineEditingHandler
		method, query, form, suffix string
		code                        int
		reply                       string
		writes                      int32
		status                      int
		want                        string
	}{
		{"expired run", (*Router).handleExecutePipelineSubmit, "POST", "", "{}", ":execute", 401, pipelineEditingDeniedJSON, 1, 303, "login"},
		{"invalid run", (*Router).handleExecutePipelineSubmit, "POST", "", "{}", ":execute", 202, "{", 1, 500, "EXECUTION_FAILED"},
		{"bootstrap denied", (*Router).handleBootstrapPipelineCheckpointsSubmit, "POST", "", "{}", ":bootstrap-checkpoints", 403, pipelineEditingDeniedJSON, 1, 403, "ACCESS_DENIED"},
		{"bootstrap failed", (*Router).handleBootstrapPipelineCheckpointsSubmit, "POST", "", "{}", ":bootstrap-checkpoints", 503, "", 1, 502, "BOOTSTRAP_FAILED"},
		{"expired pause", (*Router).handlePipelineExecutionControl, "POST", "", pause, "/execution-control", 401, pipelineEditingDeniedJSON, 1, 303, "login"},
		{"broken pause", (*Router).handlePipelineExecutionControl, "POST", "", pause, "/execution-control", 200, "{", 1, 502, "could not be saved"},
		{"denied pause", (*Router).handlePipelineExecutionControl, "POST", "", pause, "/execution-control", 403, pipelineEditingDeniedJSON, 1, 403, "Check target access"},
		{"expired state", (*Router).handlePipelineExecutionControl, "GET", "", "", "/execution-control", 401, pipelineEditingDeniedJSON, 0, 303, "login"},
		{"broken state", (*Router).handlePipelineExecutionControl, "GET", "", "", "/execution-control", 200, "{", 0, 502, "could not be loaded"},
		{"denied state", (*Router).handlePipelineExecutionControl, "GET", "", "", "/execution-control", 403, pipelineEditingDeniedJSON, 0, 403, "unavailable"},
		{"expired rotation", (*Router).handlePipelineWebhookSecretRotation, "POST", "", rotate, "/rotate", 401, pipelineEditingDeniedJSON, 1, 303, "login"},
		{"broken rotation", (*Router).handlePipelineWebhookSecretRotation, "POST", "", rotate, "/rotate", 200, "{", 1, 502, "Bad Gateway"},
		{"denied rotation", (*Router).handlePipelineWebhookSecretRotation, "POST", "", rotate, "/rotate", 403, pipelineEditingDeniedJSON, 1, 403, "Forbidden"},
		{"expired preparation", (*Router).handlePipelineWebhookSecretRotation, "GET", "", "", "/rotate", 401, pipelineEditingDeniedJSON, 0, 303, "login"},
		{"broken preparation", (*Router).handlePipelineWebhookSecretRotation, "GET", "", "", "/rotate", 200, "{", 0, 502, "Bad Gateway"},
		{"denied preparation", (*Router).handlePipelineWebhookSecretRotation, "GET", "", "", "/rotate", 403, pipelineEditingDeniedJSON, 0, 403, "Forbidden"},
		{"missing etag", (*Router).handlePipelineWebhookSecretRotation, "GET", "", "", "/rotate", 200, "{}", 0, 502, "Bad Gateway"},
		{"expired template", (*Router).handlePipelineBackendTemplateReview, "GET", digest, "", "/template-review", 401, pipelineEditingDeniedJSON, 1, 303, "login"},
		{"broken template", (*Router).handlePipelineBackendTemplateReview, "GET", digest, "", "/template-review", 200, "{", 1, 502, "Bad Gateway"},
		{"denied template", (*Router).handlePipelineBackendTemplateReview, "GET", digest, "", "/template-review", 403, pipelineEditingDeniedJSON, 1, 403, "Forbidden"},
		{"expired setup", (*Router).handlePipelineBackendTemplateReview, "POST", digest, "", "/pipeline-backend", 401, pipelineEditingDeniedJSON, 1, 303, "login"},
		{"broken setup", (*Router).handlePipelineBackendTemplateReview, "POST", digest, "", "/pipeline-backend", 200, "{", 1, 502, "Bad Gateway"},
		{"conflicting setup", (*Router).handlePipelineBackendTemplateReview, "POST", digest, "", "/pipeline-backend", 409, pipelineEditingDeniedJSON, 1, 409, "Request a new repository review"},
		{"denied setup", (*Router).handlePipelineBackendTemplateReview, "POST", digest, "", "/pipeline-backend", 403, pipelineEditingDeniedJSON, 1, 403, "could not finish"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status, body, location := exercisePipelineEditingHandler(t, tc.handler, tc.method, pipelineEditingTargetPath+tc.query, tc.form, tc.writes, func(w http.ResponseWriter, r *http.Request) {
				if !strings.HasSuffix(r.URL.Path, tc.suffix) {
					http.NotFound(w, r)
					return
				}
				if tc.form == pause && r.Method == "GET" {
					writeJSON(w, `{"paused":false,"revision":1}`)
					return
				}
				if tc.form == rotate {
					assert.Equal(t, "old", r.Header.Get("If-Match"))
				}
				writePipelineEditingReply(w, tc.code, tc.reply)
			})
			assert.Equal(t, tc.status, status)
			assertPipelineEditingResponse(t, status, body, location, tc.want)
		})
	}
}
