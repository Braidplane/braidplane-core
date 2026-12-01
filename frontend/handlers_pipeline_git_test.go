package frontend

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
	"github.com/gofiber/fiber/v3"
	"github.com/gofiber/fiber/v3/middleware/session"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPipelineGitWorkflow(t *testing.T) {
	t.Parallel()
	for _, scenario := range []string{"preview", "apply", "stale", "missing preview", "changed directory", "selected pipeline sync denied", "deploy", "review deployment targets", "submit without target review", "environment list forbidden", "environment deploy only", "protected", "bindings", "deployment conflict", "disabled target", "unauthorized", "cross tenant", "csrf", "pipeline named sync", "compile projection", "compile without deployment read", "invalid projection", "compile scopes", "invalid scopes", "deploy denied", "compile denied", "backend compile denied"} {
		t.Run(scenario, func(t *testing.T) {
			t.Parallel()
			updateDenied := scenario == "deploy denied" || scenario == "compile denied"
			calls := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if scenario == "selected pipeline sync denied" && strings.HasSuffix(req.URL.Path, "/authorization/permissions") {
					permissions := []api.Permission{{Resource: "pipelines", Action: "read"}}
					if req.URL.Query().Get("target_kind") == "pipelines" && req.URL.Query().Get("target_slug") == "daily-sync" {
						permissions = append(permissions, api.Permission{Resource: "pipelines", Action: "update"})
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"permissions": permissions})
					return
				}
				if scenario == "environment deploy only" && strings.HasSuffix(req.URL.Path, "/authorization/permissions") {
					permissions := []api.Permission{{Resource: "pipelines", Action: "read"}}
					if req.URL.Query().Get("target_kind") == "deployment_targets" && req.URL.Query().Get("environment_slug") == "dev" && req.URL.Query().Get("project_slug") == "default" && req.URL.Query().Get("target_slug") == "daily-sync" {
						permissions = append(permissions, api.Permission{Resource: "pipelines", Action: "update"})
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"permissions": permissions})
					return
				}
				if !updateDenied && scenario != "unauthorized" && handleTestAdminRolePermissions(w, req) {
					return
				}
				path := req.URL.Path
				switch {
				case path == "/api/organizations":
					role := "admin"
					if scenario == "unauthorized" || updateDenied {
						role = "viewer"
					}
					_, _ = w.Write([]byte(`{"organizations":[{"slug":"acme-hq","name":"Acme","member_role":"` + role + `"}]}`))
				case path == "/api/organizations/acme-hq/authorization/permissions" && updateDenied:
					_, _ = w.Write([]byte(`{"slug":"viewer","permissions":[{"resource":"pipelines","action":"read"}]}`))
				case path == "/api/organizations/acme-hq/projects":
					_, _ = w.Write([]byte(`{"projects":[{"slug":"default","name":"Default"}]}`))
				case path == "/api/organizations/acme-hq/projects/default/pipelines/sync":
					calls++
					w.WriteHeader(http.StatusNotFound)
					_, _ = w.Write([]byte(`{"error":{"message":"Pipeline unavailable"}}`))
				case path == "/api/organizations/acme-hq/projects/default":
					_, _ = w.Write([]byte(`{"slug":"default","name":"Default","pipeline_backend":{"data_source_slug":"git-source","repo":"https://example.com/repo.git","tracked_branch":"main"}}`))
				case path == "/api/organizations/acme-hq/projects/default/environments":
					if scenario == "environment list forbidden" {
						w.WriteHeader(http.StatusForbidden)
						return
					}
					_, _ = w.Write([]byte(`{"project_environments":[{"environment_slug":"dev","environment_name":"Development","is_default":true,"environment_protected":true}]}`))
				case strings.HasSuffix(path, "/pipelines/daily-sync/versions/exact-version/compiled-plans"):
					calls++
					assert.Equal(t, "dev", req.URL.Query().Get("environment_slug"))
					if scenario == "backend compile denied" {
						w.WriteHeader(http.StatusForbidden)
						_, _ = w.Write([]byte(`{"error":{"code":"AUTH_FORBIDDEN","message":"Compile permission was revoked."}}`))
						return
					}
					var body api.PipelineCompilationRequest
					if !assert.NoError(t, json.NewDecoder(req.Body).Decode(&body)) || !assert.NotNil(t, body.Projection) || !assert.Len(t, body.Projection.Inputs, 1) {
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					assert.Equal(t, "mapping/v1", body.Projection.Inputs[0].Mapping.Id)
					assert.Len(t, body.Projection.Inputs[0].Mapping.Types, 5)
					if scenario == "compile scopes" {
						if !assert.NotNil(t, body.ResourceScopes) || !assert.Len(t, *body.ResourceScopes, 1) {
							w.WriteHeader(http.StatusBadRequest)
							return
						}
						assert.Equal(t, "source", (*body.ResourceScopes)[0].Scope.DataSource)
					}
					_, _ = w.Write([]byte(`{"pipeline_slug":"daily-sync","spec_hash":"exact-version","digest":"sha256:retained","status":"available","admission_enabled":true,"pins":[],"operations":[]}`))
				case strings.HasSuffix(path, "/pipelines/daily-sync/versions/exact-version"):
					_, _ = w.Write([]byte(`{"pipeline_slug":"daily-sync","spec_hash":"exact-version","git_commit_sha":"abc123","composition_admission_enabled":true}`))
				case strings.HasSuffix(path, "/pipelines:reconcile"):
					calls++
					var body api.PipelineReconcileRequest
					if !assert.NoError(t, json.NewDecoder(req.Body).Decode(&body)) {
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					if !assert.NotNil(t, body.DryRun) {
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					assert.Equal(t, &[]api.Slug{"daily-sync"}, body.PipelineSlugs)
					if scenario == "preview" {
						assert.True(t, *body.DryRun)
						assert.Nil(t, body.ExpectedSource)
					} else {
						assert.False(t, *body.DryRun)
						if !assert.NotNil(t, body.ExpectedSource) {
							return
						}
						assert.Equal(t, "abc123", body.ExpectedSource.Commit)
						assert.Equal(t, "git-source", body.ExpectedSource.DataSourceSlug)
					}
					if scenario == "stale" {
						w.WriteHeader(http.StatusConflict)
						_, _ = w.Write([]byte(`{"error":{"message":"changed"}}`))
						return
					}
					_ = json.NewEncoder(w).Encode(map[string]any{
						"pipeline_dir": "pipelines", "dry_run": *body.DryRun, "source": map[string]string{"data_source_slug": "git-source", "repo": "https://example.com/repo.git", "ref": "refs/heads/main", "commit": "abc123"},
						"summary":  map[string]int{"synced": 1, "failed": 1},
						"synced":   []map[string]string{{"pipeline_slug": "daily-sync", "source_path": "pipelines/daily-sync.yaml", "spec_hash": "exact-version"}},
						"failures": []map[string]string{{"pipeline_path": "pipelines/broken.yaml", "stage": "load", "message": "secret provider error MUST NOT RENDER"}},
					})
				case strings.HasSuffix(path, "/pipelines/daily-sync/deployment:preview"):
					var body api.PipelineDeploymentPreviewRequest
					assert.Equal(t, http.MethodPost, req.Method)
					assert.NoError(t, json.NewDecoder(req.Body).Decode(&body))
					assert.Equal(t, "exact-version", body.SpecHash)
					writeJSON(w, `{"candidate_spec_hash":"exact-version","current_spec_hash":"old-version","deployment_revision":7,"preview_digest":"sha256:reviewed","current_targets_status":"live",
						"candidate_targets":[{"step_slug":"persist","role":"write","data_source_slug":"synth-warehouse","data_source_type":"postgres","operation_type":"sql","operation_slug":"save-orders"}],
						"target_changes":[
							{"kind":"changed","before":{"step_slug":"persist","role":"write","data_source_slug":"synth-warehouse-v1","data_source_type":"postgres","operation_type":"sql","operation_slug":"save-orders"},"after":{"step_slug":"persist","role":"write","data_source_slug":"synth-warehouse-v2","data_source_type":"postgres","operation_type":"sql","operation_slug":"save-orders"}},
							{"kind":"changed","before":{"step_slug":"read","role":"read","data_source_slug":"synth-input","data_source_type":"postgres","operation_type":"sql"},"after":{"step_slug":"read","role":"read","data_source_slug":"synth-input","data_source_type":"postgres","operation_type":"sql"}}
						]}`)
				case strings.HasSuffix(path, "/pipelines/daily-sync/deployment") || strings.HasSuffix(path, "/pipelines/daily-sync:deploy"):
					if req.Method == http.MethodGet {
						if scenario == "compile without deployment read" {
							w.WriteHeader(http.StatusForbidden)
							writeJSON(w, `{"error":{"code":"AUTH_FORBIDDEN","message":"Current deployment access denied."}}`)
							return
						}
						if scenario == "review deployment targets" {
							writeJSON(w, `{"pipeline_slug":"daily-sync","environment_slug":"dev","current_version_spec_hash":"earlier-version","revision":6,"previous_version_spec_hash":"earlier-rollback","previous_resolution_digest":"sha256:earlier-rollback"}`)
							return
						}
						_, _ = w.Write([]byte(`{"pipeline_slug":"daily-sync","environment_slug":"dev","current_version_spec_hash":"old-version","revision":7}`))
						return
					}
					calls++
					var body api.PipelineDeploymentRequest
					if !assert.NoError(t, json.NewDecoder(req.Body).Decode(&body)) {
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					assert.Equal(t, "exact-version", body.SpecHash)
					assert.Equal(t, new("sha256:reviewed"), body.PreviewDigest)
					if !assert.NotNil(t, body.ExpectedCurrentSpecHash) {
						return
					}
					assert.Equal(t, "old-version", *body.ExpectedCurrentSpecHash)
					assert.NotNil(t, body.ExpectedRevision)
					if body.ExpectedRevision != nil {
						assert.EqualValues(t, 7, *body.ExpectedRevision)
					}
					if scenario == "bindings" || scenario == "protected" {
						w.WriteHeader(http.StatusBadRequest)
						_, _ = w.Write([]byte(`{"error":{"message":"Missing binding or protected environment confirmation"}}`))
						return
					}
					if scenario == "deployment conflict" {
						w.WriteHeader(http.StatusConflict)
						_, _ = w.Write([]byte(`{"error":{"message":"Deployment conflict"}}`))
						return
					}
					if !assert.NotNil(t, body.ProtectedEnvironmentConfirmation) {
						return
					}
					assert.Equal(t, "dev", *body.ProtectedEnvironmentConfirmation)
					_, _ = w.Write([]byte(`{"pipeline_slug":"daily-sync","environment_slug":"dev","current_version_spec_hash":"exact-version"}`))
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer server.Close()
			store := session.NewStore()
			router, err := newHandlerTestRouter(server.URL, slog.New(slog.DiscardHandler), store)
			require.NoError(t, err)
			app := fiber.New()
			registerTestSessionRoute(app, store)
			router.RegisterRoutes(app, CommunityPresentation{})
			cookie := getAuthenticatedSessionCookie(t, app)
			path := "/orgs/acme-hq/projects/default/pipeline-sync"
			form := url.Values{"pipeline_dir": {"pipelines"}, "action": {"apply"}, "pipeline_slug": {"daily-sync"}, "environment_slug": {"dev"}, "data_source_slug": {"git-source"}, "repo": {"https://example.com/repo.git"}, "ref": {"refs/heads/main"}, "commit": {"abc123"}}
			switch scenario {
			case "preview":
				form.Set("action", "preview")
			case "missing preview":
				form.Del("commit")
			case "changed directory":
				form.Set("pipeline_dir", "previous-directory")
			case "cross tenant":
				path = "/orgs/other/projects/default/pipeline-sync"
			case "deploy", "review deployment targets", "submit without target review", "environment list forbidden", "environment deploy only", "protected", "bindings", "deployment conflict", "disabled target", "compile projection", "compile without deployment read", "invalid projection", "compile scopes", "invalid scopes", "deploy denied", "compile denied", "backend compile denied":
				path = "/orgs/acme-hq/projects/default/pipelines/daily-sync/deploy"
				form = url.Values{"spec_hash": {"exact-version"}, "environment_slug": {"dev"}, "expected_current_spec_hash": {"old-version"}, "expected_revision": {"7"}, "preview_digest": {"sha256:reviewed"}, "protected_environment_confirmation": {"dev"}}
				if scenario == "compile projection" || scenario == "compile without deployment read" || scenario == "invalid projection" || scenario == "compile scopes" || scenario == "invalid scopes" {
					form.Set("action", "compile")
					form.Set("projection", `{"inputs":[{"contract_slug":"orders","revision_slug":"v1","schema_object_id":"row","digest":"sha256:exact","mapping":{"id":"mapping/v1","representation":"json","root_shape":"object","types":["object","integer","instant","vector","number"]}}]}`)
					if scenario == "compile scopes" {
						form.Set("resource_scopes", `[{"step":"fetch","role":"query","scope":{"policy_id":"s3/relative-key/v1","data_source":"source","operation":"orders","contract":"orders","revision":"v1","object_id":"row","representation":"rows","s3":{"endpoint":"https://storage.example","region":"test","bucket":"fixed-bucket","prefix":"imports","dynamic_key":true,"force_path_style":false}}}]`)
					}
					if scenario == "invalid scopes" {
						form.Set("resource_scopes", `[{"credential":"private"}]`)
					}
					if scenario == "invalid projection" {
						form.Set("projection", `{"document":"private-body"}`)
					}
				}
				if scenario == "disabled target" {
					form.Set("environment_slug", "disabled")
				}
				if scenario == "protected" {
					form.Del("protected_environment_confirmation")
				}
				if scenario == "compile denied" || scenario == "backend compile denied" {
					form.Set("action", "compile")
				}
			}
			method := http.MethodPost
			if scenario == "submit without target review" {
				form.Del("preview_digest")
			}
			if scenario == "review deployment targets" {
				method = http.MethodGet
				path += "?" + form.Encode()
			}
			if scenario == "pipeline named sync" {
				method = http.MethodGet
				path = "/orgs/acme-hq/projects/default/pipelines/sync"
			}
			req := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(form.Encode()))
			req.Header.Set("Content-Type", fiber.MIMEApplicationForm)
			req.Header.Set("Cookie", cookie)
			if updateDenied {
				req.Header.Set("HX-Request", "true")
			}
			if scenario != "csrf" {
				addCSRFToken(t, app, req)
			}
			response, err := app.Test(req, fiber.TestConfig{Timeout: 0})
			require.NoError(t, err)
			defer func() { _ = response.Body.Close() }()
			body, err := io.ReadAll(response.Body)
			require.NoError(t, err)
			html := string(body)
			switch scenario {
			case "selected pipeline sync denied":
				require.Equal(t, http.StatusForbidden, response.StatusCode)
				require.Contains(t, html, "update pipelines to sync from Git")
				require.Zero(t, calls)
			case "environment list forbidden":
				require.Equal(t, http.StatusForbidden, response.StatusCode)
				require.Contains(t, html, "requires environment read access on the project")
				require.Zero(t, calls)
			case "backend compile denied":
				require.Equal(t, http.StatusForbidden, response.StatusCode)
				require.Contains(t, html, "Compile permission was revoked.")
				require.Contains(t, html, "Selected immutable version")
				require.Contains(t, html, "Review current deployment")
				require.NotContains(t, html, ">Compile selected version</button>")
				require.NotContains(t, html, "Confirm protected environment")
				require.Equal(t, 1, calls)
			case "deploy denied", "compile denied":
				require.Equal(t, http.StatusForbidden, response.StatusCode)
				require.Equal(t, "true", response.Header.Get("X-Braidplane-Pipeline-Access-Denied"))
				require.Contains(t, html, "You need permission to update pipelines")
				require.Contains(t, html, "Selected immutable version")
				require.Contains(t, html, "Currently deployed:")
				require.NotContains(t, html, ">Compile selected version</button>")
				require.NotContains(t, html, "Confirm protected environment")
				require.Zero(t, calls)
			case "compile without deployment read":
				require.Equal(t, 1, calls)
				require.Contains(t, html, "sha256:retained")
				require.Contains(t, html, "Current deployment access denied.")
				require.NotContains(t, html, ">Deploy to dev</button>")
			case "compile projection", "compile scopes":
				require.Equal(t, 1, calls)
				require.Contains(t, html, "sha256:retained")
				require.Contains(t, html, "Rich projection selection")
				require.Contains(t, html, "vector")
				require.Contains(t, html, "Compile selected version")
				require.NotContains(t, html, "Deployed exact-version")
			case "invalid scopes":
				require.Equal(t, 0, calls)
				require.Contains(t, html, "Enter one valid resource scope JSON array")
			case "invalid projection":
				require.Zero(t, calls)
				require.Contains(t, html, "Enter one valid projection selection JSON object")
			case "pipeline named sync":
				require.Equal(t, 1, calls)
				require.Contains(t, html, "Pipeline details")
			case "unauthorized", "cross tenant", "csrf":
				require.Equal(t, http.StatusForbidden, response.StatusCode)
				require.Zero(t, calls)
			case "changed directory":
				require.Contains(t, html, "Git directory changed since preview")
				require.Zero(t, calls)
			case "missing preview":
				require.Contains(t, html, "Preview Git changes before applying")
				require.Zero(t, calls)
			case "disabled target":
				require.Contains(t, html, "Choose an environment enabled")
				require.Zero(t, calls)
			case "stale":
				require.Contains(t, html, "Git source changed since preview")
				require.NotContains(t, html, "Apply Git changes")
			case "preview":
				require.Contains(t, html, "Sync preview")
				require.Contains(t, html, `name="commit" value="abc123"`)
				require.NotContains(t, html, ">Deploy version</a>")
			case "apply":
				require.Contains(t, html, "Sync completed with failures")
				require.Contains(t, html, "spec_hash=exact-version")
				require.Contains(t, html, "pipelines/broken.yaml")
				require.NotContains(t, html, "MUST NOT RENDER")
			case "environment deploy only":
				require.Equal(t, http.StatusOK, response.StatusCode)
				require.Contains(t, html, "Deployed exact-version to dev")
				require.NotContains(t, html, ">Compile selected version</button>")
				require.Equal(t, 1, calls)
			case "deploy":
				require.Contains(t, html, "Deployed exact-version to dev")
				require.Contains(t, html, "Open pipeline to run")
				require.Contains(t, html, `href="/builder?org_slug=acme-hq&amp;pipeline_slug=daily-sync&amp;project_slug=default&amp;target_environment_slug=dev"`)
			case "review deployment targets":
				require.Contains(t, html, `Currently deployed: <span class="font-mono">old-version</span>`)
				require.Contains(t, html, `name="expected_current_spec_hash" value="old-version"`)
				require.NotContains(t, html, "earlier-version")
				require.NotContains(t, html, "earlier-rollback")
				require.Contains(t, html, "Resolved targets")
				require.Contains(t, html, "synth-warehouse")
				require.Contains(t, html, "save-orders")
				require.Contains(t, html, "synth-warehouse-v1")
				require.Contains(t, html, "synth-warehouse-v2")
				require.Contains(t, html, "Details hidden from the preview changed.")
				require.Contains(t, html, `name="preview_digest" value="sha256:reviewed"`)
				require.Zero(t, calls)
			case "submit without target review":
				require.Contains(t, html, "Review the resolved target before deploying.")
				require.NotContains(t, html, `name="preview_digest"`)
				require.Zero(t, calls)
			case "deployment conflict":
				require.Contains(t, html, "Review the resolved target before retrying.")
				require.NotContains(t, html, ">Deploy to dev</button>")
			default:
				require.Contains(t, html, "Missing binding or protected environment confirmation")
				require.Contains(t, html, `value="exact-version"`)
				require.NotContains(t, html, "Deployed exact-version")
			}
		})
	}
}
