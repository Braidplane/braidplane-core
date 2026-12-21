package frontend

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/gofiber/fiber/v3"
	"github.com/gofiber/fiber/v3/middleware/session"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	pipelineEditingProjectAPIPath  = "/api/organizations/acme-hq/projects/default"
	pipelineEditingPipelineAPIPath = pipelineEditingProjectAPIPath + "/pipelines/acme-users-sync"
	pipelineEditingPath            = "/acme-hq/default/acme-users-sync"
	pipelineEditingTargetPath      = "/target" + pipelineEditingPath + "/dev/source/hook"
	pipelineEditingConflictJSON    = `{"error":{"code":"PIPELINE_DRAFT_CONFLICT","message":"draft changed"},"pipeline_slug":"acme-users-sync","current_spec_hash":"new-hash","draft_preserved":true}`
	pipelineEditingDeniedJSON      = `{"error":{"code":"ACCESS_DENIED","message":"Repository unavailable"}}`
)

type pipelineEditingHandler func(*Router, fiber.Ctx) error

// Exercise the handler after route middleware, counting all non-GET requests, including previews.

func exercisePipelineEditingHandler(t *testing.T, h pipelineEditingHandler, method, path, body string, writes int32, backend http.HandlerFunc) (int, string, string) {
	t.Helper()
	var count atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodGet {
			count.Add(1)
		} else {
			if handleTestAdminRolePermissions(w, r) {
				return
			}
			if r.URL.Path == "/api/organizations" && path != builderPath {
				writeJSON(w, `{"organizations":[{"slug":"acme-hq","name":"Acme","member_role":"admin"}]}`)
				return
			}
		}
		if backend != nil {
			backend(w, r)
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(server.Close)
	store := session.NewStore()
	t.Cleanup(func() { assert.NoError(t, store.Storage.Close()) })
	router, err := newHandlerTestRouter(server.URL, slog.New(slog.DiscardHandler), store)
	require.NoError(t, err)
	app := fiber.New()
	handler := func(c fiber.Ctx) error { return h(router, c) }
	app.Get(builderPath, handler)
	app.All("/target/:slug/:projectSlug/:pipelineSlug/:environmentSlug/:dataSourceRefSlug/:triggerSlug", handler)
	app.All("/query/:slug/:dsSlug/:querySlug", handler)
	app.All("/:slug/:projectSlug/:pipelineSlug/:creationSlug?", handler)
	req := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(body))
	req.Header.Set("Cookie", "session=test-session")
	req.Header.Set("Content-Type", fiber.MIMEApplicationJSON)
	if strings.Contains(body, "=") && !strings.HasPrefix(body, "{") {
		req.Header.Set("Content-Type", fiber.MIMEApplicationForm)
	}
	resp, err := app.Test(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	assert.Equal(t, writes, count.Load(), "backend non-GET requests")
	return resp.StatusCode, string(raw), resp.Header.Get("Location")
}

func pipelineEditingDraftFixture(t *testing.T) (string, string) {
	t.Helper()
	state, err := builderStateFromPipelineSpec("single-query.pipeline.yaml", mustReadPipelineFixture(t, "single-query.pipeline.yaml"))
	require.NoError(t, err)
	state.Context.ExpectedVersionID = new("old-hash")
	raw, err := serializeBuilderStateCanonical(state)
	require.NoError(t, err)
	pipeline, err := builderStateToDraftPipeline(state)
	require.NoError(t, err)
	spec, err := json.Marshal(pipeline)
	require.NoError(t, err)
	return string(raw), fmt.Sprintf(`{"slug":"acme-users-sync","source_path":"pipeline.yaml","current_version_spec_hash":"new-hash","draft":{"pipeline_slug":"acme-users-sync","based_on_spec_hash":"new-hash","spec":%s},"spec":%s}`, spec, spec)
}

func TestPipelineEditingRejectsInvalidRouteContext(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name    string
		handler pipelineEditingHandler
		parts   int
	}{
		{"setup", (*Router).handlePipelineBindingSetup, 3},
		{"save", (*Router).handleBuilderSave, 2},
		{"publish", (*Router).handleBuilderPublishPipelineDraft, 3},
		{"refresh", (*Router).handleBuilderRefreshPipelineProposal, 3},
		{"discard", (*Router).handleBuilderDiscardPipelineDraft, 3},
		{"canonical", (*Router).handleGetCanonicalPipelineState, 3},
		{"review", (*Router).handleBuilderProposalReview, 3},
		{"execute", (*Router).handleExecutePipelineSubmit, 4},
		{"bootstrap", (*Router).handleBootstrapPipelineCheckpointsSubmit, 4},
		{"create", (*Router).handleBuilderCreatePipeline, 2},
		{"catalog", (*Router).handleProjectPipelinesPage, 2},
		{"detail", (*Router).handleProjectPipelineDetailPage, 3},
		{"deployment", (*Router).handleProjectPipelineDeploymentDetailPage, 3},
		{"delete", (*Router).handleDeletePipelineDraftSubmit, 4},
		{"revalidate", (*Router).handleRevalidatePipelineSubmit, 4},
		{"sync", (*Router).handlePipelineSync, 2},
		{"deploy", (*Router).handlePipelineDeploy, 3},
		{"pause", (*Router).handlePipelineExecutionControl, 4},
		{"bind", (*Router).handlePipelineUpsertDataSourceBindingSubmit, 5},
		{"unbind", (*Router).handlePipelineDeleteDataSourceBindingSubmit, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for i := range tc.parts {
				parts := strings.Split(pipelineEditingTargetPath, "/")
				parts[i+2] = "!"
				status, _, _ := exercisePipelineEditingHandler(t, tc.handler, "POST", strings.Join(parts, "/"), "", 0, nil)
				assert.Equal(t, 400, status, "invalid path part %d", i)
			}
		})
	}
}

func TestPipelineEditingInvalidActionInputs(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name             string
		handler          pipelineEditingHandler
		path, body, want string
	}{
		{"missing version", (*Router).handlePipelineBindingSetup, pipelineEditingPath, "", "select a pipeline version"},
		{"invalid setup target", (*Router).handlePipelineBindingSetup, pipelineEditingPath + "?environment_slug=!", "", "Bad Request"},
		{"invalid evidence context", (*Router).handleBuilderRunEvidence, pipelineEditingPath, "", "Bad Request"},
		{"invalid project binding", (*Router).handleProjectOverviewUpsertDataSourceBindingSubmit, pipelineEditingPath, "", "invalid binding context"},
		{"invalid project removal", (*Router).handleProjectOverviewDeleteDataSourceBindingSubmit, pipelineEditingPath, "", "invalid binding context"},
		{"empty import", (*Router).handleBuilderImport, pipelineEditingPath, "", "empty payload"},
		{"broken import", (*Router).handleBuilderImport, pipelineEditingPath, "{", "invalid JSON payload"},
		{"blank source", (*Router).handleBuilderImport, pipelineEditingPath, "{}", "source is required"},
		{"invalid execute", (*Router).handleExecutePipelineSubmit, pipelineEditingTargetPath, "{", "invalid request payload"},
		{"invalid bootstrap", (*Router).handleBootstrapPipelineCheckpointsSubmit, pipelineEditingTargetPath, "{", "Bad Request"},
		{"invalid revision", (*Router).handlePipelineExecutionControl, pipelineEditingTargetPath, "expected_revision=-1&paused=true", "Bad Request"},
		{"missing etag", (*Router).handlePipelineWebhookSecretRotation, pipelineEditingTargetPath, "", "Bad Request"},
		{"invalid trigger", (*Router).handlePipelineWebhookSecretRotation, pipelineEditingTargetPath + "!", "", "Bad Request"},
		{"missing digest", (*Router).handlePipelineBackendTemplateReview, pipelineEditingPath, "", "Bad Request"},
		{"invalid digest", (*Router).handlePipelineBackendTemplateReview, pipelineEditingPath + "?review=sha256:" + strings.Repeat("x", 64), "", "Bad Request"},
		{"invalid schema source", (*Router).handleBuilderSchema, pipelineEditingPath + "?org_slug=acme-hq", "", "Bad Request"},
		{"invalid proposal", (*Router).handlePipelineCreationProgress, pipelineEditingPath + "/!", "", "Invalid proposal context"},
		{"invalid query", (*Router).handleQueryPipelineSetup, "/query/acme-hq/source/!", "", "Invalid query context"},
		{"invalid creation list", (*Router).handlePipelineCreationList, "/!/default/list", "", "Bad Request"},
		{"invalid sync selection", (*Router).handlePipelineSync, pipelineEditingPath, "pipeline_slug=!", "Bad Request"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status, body, _ := exercisePipelineEditingHandler(t, tc.handler, "POST", tc.path, tc.body, 0, nil)
			assert.Equal(t, 400, status)
			assert.Contains(t, body, tc.want)
		})
	}
}

func writePipelineEditingReply(w http.ResponseWriter, code int, body string) {
	w.WriteHeader(code)
	_, _ = io.WriteString(w, body)
}

func TestPipelineEditingDiscardAndRevalidateActions(t *testing.T) {
	t.Parallel()
	_, current := pipelineEditingDraftFixture(t)
	for _, action := range []struct {
		name    string
		handler pipelineEditingHandler
		method  string
		success int
		failure string
	}{
		{"discard", (*Router).handleDeletePipelineDraftSubmit, "DELETE", 204, "while discarding"},
		{"revalidate", (*Router).handleRevalidatePipelineSubmit, "POST", 200, "while revalidating"},
	} {
		t.Run(action.name, func(t *testing.T) {
			for _, tc := range []struct {
				name                string
				read, write, status int
				want                string
			}{
				{"expired read", 401, 0, 303, "login"},
				{"failed read", 503, 0, 503, "while loading pipeline details"},
				{"expired write", 200, 401, 303, "login"},
				{"failed write", 200, 503, 503, action.failure},
				{"saved", 200, action.success, 303, "/pipelines"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					var writes int32
					if tc.write != 0 {
						writes++
					}
					status, body, location := exercisePipelineEditingHandler(t, action.handler, "POST", pipelineEditingTargetPath+"?return_to=/pipelines", "", writes, func(w http.ResponseWriter, r *http.Request) {
						if r.Method != "GET" {
							assert.Equal(t, action.method, r.Method)
							assert.Contains(t, r.URL.Path, "acme-users-sync")
							if tc.write == 0 {
								http.NotFound(w, r)
								return
							}
							if tc.write == 200 {
								writeJSON(w, "{}")
								return
							}
							if tc.write == 401 {
								writePipelineEditingReply(w, 401, pipelineEditingDeniedJSON)
								return
							}
							w.WriteHeader(tc.write)
							return
						}
						if r.URL.Path == pipelineEditingPipelineAPIPath {
							if tc.read == 200 {
								writeJSON(w, current)
							} else {
								w.WriteHeader(tc.read)
							}
							return
						}
						http.NotFound(w, r)
					})
					assert.Equal(t, tc.status, status)
					if tc.status == 303 {
						assert.Contains(t, location, tc.want)
					} else {
						assert.Contains(t, body, tc.want)
					}
				})
			}
		})
	}
}

func TestPipelineEditingDetailAndBuilderResponses(t *testing.T) {
	t.Parallel()
	_, current := pipelineEditingDraftFixture(t)
	const deepLink = pipelineEditingPath + "?org_slug=acme-hq&project_slug=default&pipeline_slug=acme-users-sync"
	for _, tc := range []struct {
		name         string
		handler      pipelineEditingHandler
		method, path string
		code         int
		reply        string
		status       int
		want         string
	}{
		{"review", (*Router).handleBuilderProposalReview, "GET", pipelineEditingPath, 200, current, 200, `"matches_canonical_source":true`},
		{"no draft", (*Router).handleBuilderProposalReview, "GET", pipelineEditingPath, 200, "{}", 422, "PROPOSAL_REVIEW_INVALID"},
		{"missing canonical", (*Router).handleGetCanonicalPipelineState, "GET", pipelineEditingPath, 503, "", 500, "canonical pipeline state could not be loaded"},
		{"review denied", (*Router).handleBuilderProposalReview, "GET", pipelineEditingPath, 403, pipelineEditingDeniedJSON, 403, "ACCESS_DENIED"},
		{"review unavailable", (*Router).handleBuilderProposalReview, "GET", pipelineEditingPath, 503, "", 503, "PROPOSAL_REVIEW_UNAVAILABLE"},
		{"detail unavailable", (*Router).handleProjectPipelineDetailPage, "GET", pipelineEditingPath, 503, "", 503, "while loading pipeline details"},
		{"detail expired", (*Router).handleProjectPipelineDetailPage, "GET", pipelineEditingPath, 401, "", 303, "login"},
		{"invalid environment", (*Router).handleProjectPipelineDeploymentDetailPage, "GET", pipelineEditingPath + "?environment_slug=!", 404, "", 400, "Invalid project runtime target"},
		{"deployment unavailable", (*Router).handleProjectPipelineDeploymentDetailPage, "GET", pipelineEditingTargetPath, 503, "", 503, "while loading pipeline details"},
		{"deployment expired", (*Router).handleProjectPipelineDeploymentDetailPage, "GET", pipelineEditingTargetPath, 401, "", 303, "login"},
		{"missing pointer", (*Router).handleProjectPipelineDeploymentDetailPage, "GET", pipelineEditingTargetPath, 200, current, 404, "Deployment pointer is unavailable"},
		{"unknown example", (*Router).handleBuilderBlueprintPage, "GET", pipelineEditingPath + "?pipeline_example=unknown", 404, "", 200, "Failed to load pipeline example"},
		{"broken pipeline", (*Router).handleBuilderBlueprintPage, "GET", deepLink, 200, "{", 500, "unable to load pipeline"},
		{"missing hash", (*Router).handleBuilderBlueprintPage, "GET", deepLink, 200, "{}", 500, "unable to load pipeline"},
		{"invalid project link", (*Router).handleBuilderBlueprintPage, "GET", pipelineEditingPath + "?project_slug=!", 404, "", 200, "Invalid project_slug"},
		{"invalid target link", (*Router).handleBuilderBlueprintPage, "GET", pipelineEditingPath + "?target_environment_slug=!", 404, "", 200, "Invalid target_environment_slug"},
		{"invalid pipeline link", (*Router).handleBuilderBlueprintPage, "GET", pipelineEditingPath + "?pipeline_slug=!", 404, "", 200, "Invalid pipeline_slug"},
		{"invalid target org", (*Router).handleBuilderBlueprintPage, "GET", pipelineEditingPath + "?target_org_slug=!", 404, "", 200, "Invalid target_org_slug"},
		{"invalid draft slug", (*Router).handleBuilderBlueprintPage, "GET", pipelineEditingPath + "?draft_slug=!", 404, "", 200, "Invalid draft_slug"},
		{"link expired", (*Router).handleBuilderBlueprintPage, "GET", deepLink, 401, "", 303, "login"},
		{"link unavailable", (*Router).handleBuilderBlueprintPage, "GET", deepLink, 503, "", 500, "unable to load pipeline"},
		{"unsupported source", (*Router).handleBuilderBlueprintPage, "GET", deepLink, 200, strings.Replace(current, "pipeline.yaml", "pipeline.txt", 1), 200, "Failed to prepare Git proposal review"},
		{"missing link", (*Router).handleBuilderBlueprintPage, "GET", deepLink, 404, "{}", 200, "Failed to load pipeline"},
		{"invalid link", (*Router).handleBuilderBlueprintPage, "GET", pipelineEditingPath + "?org_slug=!&pipeline_slug=orders", 404, "", 200, "Invalid org_slug"},
		{"missing target", (*Router).handleRevalidatePipelineSubmit, "POST", pipelineEditingPath, 200, current, 400, "Select a runtime target"},
		{"invalid binding", (*Router).handlePipelineUpsertDataSourceBindingSubmit, "POST", pipelineEditingTargetPath, 200, current, 400, "binding could not be saved"},
		{"expired binding", (*Router).handlePipelineUpsertDataSourceBindingSubmit, "POST", pipelineEditingTargetPath, 401, "", 303, "login"},
		{"missing binding owner", (*Router).handlePipelineUpsertDataSourceBindingSubmit, "POST", pipelineEditingTargetPath, 404, "", 400, "binding could not be saved"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status, body, location := exercisePipelineEditingHandler(t, tc.handler, tc.method, tc.path, "", 0, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == pipelineEditingPipelineAPIPath {
					writePipelineEditingReply(w, tc.code, tc.reply)
					return
				}
				http.NotFound(w, r)
			})
			assert.Equal(t, tc.status, status)
			if tc.status == 303 {
				assert.Contains(t, location, tc.want)
			} else {
				assert.Contains(t, body, tc.want)
			}
		})
	}
}

func TestPipelineEditingCatalogLoadFailures(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		code, status int
		reply, want  string
	}{
		{401, 303, pipelineEditingDeniedJSON, "login"},
		{403, 403, pipelineEditingDeniedJSON, "do not have access"},
		{503, 503, "", "while loading pipelines"},
		{200, 500, "{", "while loading pipelines"},
	} {
		t.Run(http.StatusText(tc.code), func(t *testing.T) {
			status, body, location := exercisePipelineEditingHandler(t, (*Router).handleProjectPipelinesPage, "GET", pipelineEditingPath+"?catalog=full&direction=next&cursor=more", "", 0, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == pipelineEditingProjectAPIPath+"/pipelines" {
					assert.Equal(t, "next", r.URL.Query().Get("direction"))
					writePipelineEditingReply(w, tc.code, tc.reply)
					return
				}
				http.NotFound(w, r)
			})
			assert.Equal(t, tc.status, status)
			assertPipelineEditingResponse(t, status, body, location, tc.want)
		})
	}
}

func TestPipelineEditingBindingWriteOutcomes(t *testing.T) {
	t.Parallel()
	const owner = "pipeline_slug=acme-users-sync"
	const bind = owner + "&data_source_slug=warehouse"
	for _, tc := range []struct {
		name         string
		handler      pipelineEditingHandler
		form         string
		code, status int
		want         string
	}{
		{"no source", (*Router).handleProjectOverviewUpsertDataSourceBindingSubmit, owner, 0, 400, "could not be saved"},
		{"no owner", (*Router).handleProjectOverviewDeleteDataSourceBindingSubmit, "", 0, 400, "invalid binding context"},
		{"expired save", (*Router).handleProjectOverviewUpsertDataSourceBindingSubmit, bind, 401, 303, "login"},
		{"failed save", (*Router).handleProjectOverviewUpsertDataSourceBindingSubmit, bind, 503, 503, "could not be saved"},
		{"expired delete", (*Router).handleProjectOverviewDeleteDataSourceBindingSubmit, owner, 401, 303, "login"},
		{"failed delete", (*Router).handleProjectOverviewDeleteDataSourceBindingSubmit, owner, 503, 503, "could not be removed"},
		{"removed", (*Router).handleProjectOverviewDeleteDataSourceBindingSubmit, owner, 204, 200, "binding removed"},
		{"expired pipeline save", (*Router).handlePipelineUpsertDataSourceBindingSubmit, bind, 401, 303, "login"},
		{"expired pipeline delete", (*Router).handlePipelineDeleteDataSourceBindingSubmit, owner, 401, 303, "login"},
		{"failed pipeline delete", (*Router).handlePipelineDeleteDataSourceBindingSubmit, owner, 503, 503, "could not be removed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var writes int32
			if tc.code != 0 {
				writes++
			}
			status, body, location := exercisePipelineEditingHandler(t, tc.handler, "POST", pipelineEditingTargetPath+"?list_return=recent", tc.form, writes, func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "GET" && tc.code != 0 {
					assert.Contains(t, r.URL.Path, "acme-users-sync")
					assert.Contains(t, r.URL.Path, "/dev/")
					if tc.code == 401 {
						writePipelineEditingReply(w, 401, pipelineEditingDeniedJSON)
						return
					}
					w.WriteHeader(tc.code)
					return
				}
				writeProjectBindingReloadFixture(w, r)
			})
			assert.Equal(t, tc.status, status)
			assertPipelineEditingResponse(t, status, body, location, tc.want)
		})
	}
}

func TestPipelineEditingDetailDependencyFailures(t *testing.T) {
	t.Parallel()
	_, current := pipelineEditingDraftFixture(t)
	for _, tc := range []struct {
		section, suffix string
		code, status    int
		want            string
	}{
		{"readiness", "/readiness", 401, 303, "login"},
		{"connections", "/pipeline-triggers", 401, 303, "login"},
		{"connections", "/pipeline-triggers", 503, 200, "completion subscriptions are unavailable"},
		{"deployments", "/data-source-refs", 401, 303, "login"},
		{"deployments", "/data-sources", 401, 303, "login"},
		{"deployments", "/environments", 401, 303, "login"},
		{"deployments", "/pipeline-validation-results", 401, 303, "login"},
	} {
		t.Run(tc.suffix+http.StatusText(tc.code), func(t *testing.T) {
			status, body, location := exercisePipelineEditingHandler(t, (*Router).handleProjectPipelineDetailPage, "GET", pipelineEditingTargetPath+"?section="+tc.section, "", 0, func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, tc.suffix) {
					writePipelineEditingReply(w, tc.code, pipelineEditingDeniedJSON)
					return
				}
				if r.URL.Path == pipelineEditingPipelineAPIPath {
					writeJSON(w, current)
					return
				}
				if handleTestBuilderProjectRuntimeContext(w, r) {
					return
				}
				http.NotFound(w, r)
			})
			assert.Equal(t, tc.status, status)
			assertPipelineEditingResponse(t, status, body, location, tc.want)
		})
	}
}

func TestPipelineEditingCatalogSelectionFailures(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		slug         string
		code, status int
		want         string
	}{
		{"!", 0, 400, "Selected pipeline is invalid"},
		{"acme-users-sync", 401, 303, "login"},
		{"acme-users-sync", 503, 503, "while loading pipeline details"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			status, body, location := exercisePipelineEditingHandler(t, (*Router).handleProjectPipelinesPage, "GET", pipelineEditingPath+"?catalog=full&pipeline_slug="+tc.slug, "", 0, func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case pipelineEditingProjectAPIPath + "/environments":
					writeJSON(w, `{"project_environments":[]}`)
				case pipelineEditingProjectAPIPath + "/pipelines":
					writeJSON(w, `{"pipelines":[]}`)
				case pipelineEditingPipelineAPIPath:
					if tc.code == 401 {
						writePipelineEditingReply(w, 401, pipelineEditingDeniedJSON)
						return
					}
					w.WriteHeader(503)
				default:
					http.NotFound(w, r)
				}
			})
			assert.Equal(t, tc.status, status)
			assertPipelineEditingResponse(t, status, body, location, tc.want)
		})
	}
}

func TestPipelineEditingRejectsInvalidReturnPaths(t *testing.T) {
	t.Parallel()
	assert.Empty(t, safeCurrentRequestPath("/pipelines/%ZZ", "app.example"))
	assert.Empty(t, safeCurrentRequestPath("https://app.example/pipelines", ""))
	assert.Empty(t, safeCurrentRequestPath("https://other.example/pipelines", "app.example"))
}

func assertPipelineEditingResponse(t *testing.T, status int, body, location, want string) {
	t.Helper()
	if status == http.StatusSeeOther {
		assert.Contains(t, location, want)
		return
	}
	if !strings.Contains(body, want) {
		t.Errorf("response missing %q (status %d)", want, status)
	}
}
