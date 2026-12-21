package frontend

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
	"github.com/Braidplane/braidplane-core/frontend/views"
	"github.com/gofiber/fiber/v3"
	"github.com/gofiber/fiber/v3/middleware/session"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestContractCatalogResponseDiagnostics(t *testing.T) {
	t.Parallel()
	const catalog = "/orgs/acme-hq/projects/ops/contracts"
	const backend = "/api/organizations/acme-hq/projects/ops/contracts"
	const revisions = backend + "/orders/revisions"
	const revision = revisions + "/one"
	const selected = "?selector=1&contract=orders&revision=one"
	digest := "sha256:" + strings.Repeat("a", 64)
	for _, tc := range []struct {
		name, params, target string
		upstream, status     int
		want                 string
	}{
		{"catalog denied", "", backend, 403, 403, "Contracts could not be loaded."},
		{"catalog malformed", "?selector=1", backend, 200, 502, "Contracts could not be loaded."},
		{"revisions unavailable", "?contract=orders", revisions, 503, 503, "Revisions could not be loaded."},
		{"revisions malformed", "?contract=orders", revisions, 200, 502, "Revisions could not be loaded."},
		{"revision malformed", selected, revision, 200, 502, "Revision could not be loaded."},
		{"inspection malformed", selected + "&section=document", revision + "/inspection", 200, 502, "Document inspection could not be loaded."},
		{"digest differs", selected + "&section=coverage", revision + "/inspection", 200, 200, "Revision integrity could not be confirmed."},
		{"comparison denied", selected + "&section=impact&compare_revision=two&from_pipeline=sync&to_pipeline=sync&from_plan=" + digest + "&to_plan=" + digest, backend + "/orders/impact", 403, 200, "Comparison unavailable."},
		{"consumers unavailable", selected + "&section=consumers", backend + "/orders/impact", 503, 200, "Consumers could not be loaded."},
		{"comparison form", selected + "&section=impact", "", 0, 200, "Compare revisions"},
		{"invalid page", selected + "&section=coverage&page=-1", "", 0, 400, "Bad Request"},
		{"invalid contract", "?contract=bad!", "", 0, 400, "Bad Request"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app, cookie := newQueryRouteFixture(t, func(w http.ResponseWriter, r *http.Request) bool {
				switch r.URL.Path {
				case tc.target:
					if tc.upstream == 403 && tc.target == backend+"/orders/impact" {
						var impact api.ODCSRevisionImpactRequest
						assert.NoError(t, json.NewDecoder(r.Body).Decode(&impact))
						if assert.NotNil(t, impact.FromPlan) && assert.NotNil(t, impact.ToPlan) {
							assert.Nil(t, impact.FromPlan.ProjectionInput)
							assert.Nil(t, impact.ToPlan.ProjectionInput)
						}
					}
					if tc.target == revision+"/inspection" && tc.status == 200 {
						writeJSON(w, `{"revision":{"digest":"other","document":{"title":"untrusted"}}}`)
					} else {
						w.WriteHeader(tc.upstream)
						if tc.upstream == 200 {
							writeJSON(w, "{")
						} else {
							writeJSON(w, `{"error":{"message":"internal diagnostic"}}`)
						}
					}
				case revision:
					writeJSON(w, `{"slug":"one","digest":"original","document":{},"schema_objects":[]}`)
				default:
					if strings.HasPrefix(r.URL.Path, backend) {
						t.Errorf("unexpected catalog request %s", r.URL.Path)
					}
					return false
				}
				return true
			})
			response := requestQueryRoutePage(t, app, cookie, "GET", catalog+tc.params, "", false, tc.status, tc.want)
			require.NotContains(t, response.body, "internal diagnostic")
			require.NotContains(t, response.body, "untrusted")
		})
	}
}

func TestDefinitionSnapshotAuthorityDiagnostics(t *testing.T) {
	t.Parallel()
	requested := strings.Repeat("a", 64)
	current := strings.Repeat("b", 64)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/deployment"):
			if strings.Contains(r.URL.Path, "missing") {
				w.WriteHeader(404)
				return
			}
			writeJSON(w, `{"current_version_spec_hash":"`+current+`"}`)
		case strings.HasSuffix(r.URL.Path, "/versions/"+requested):
			writeJSON(w, `{"spec_hash":"`+requested+`","created_at":"2026-03-01T00:00:00Z","git_commit_sha":"abc1234","spec":{"metadata":{"name":"Snapshot"},"steps":[]}}`)
		case strings.HasSuffix(r.URL.Path, "/versions/"+current):
			writeJSON(w, `{"spec_hash":"`+requested+`"}`)
		default:
			t.Errorf("unexpected lookup %s", r.URL.Path)
			w.WriteHeader(500)
		}
	}))
	defer server.Close()
	router, err := newHandlerTestRouter(server.URL, slog.New(slog.DiscardHandler), session.NewStore())
	require.NoError(t, err)
	app := fiber.New()
	app.Get("/", func(c fiber.Ctx) error {
		pipeline := &api.Pipeline{Slug: "sync"}
		if c.Query("definition") == "draft" && c.Query("spec_hash") == requested {
			pipeline.Draft = &api.PipelineDraft{DraftSpecHash: requested}
		}
		router.loadDefinitionInspection(c, "acme", "ops", pipeline)
		return views.DefinitionInspector("acme", "ops").Render(c.Context(), c.Response().BodyWriter())
	})
	for _, tc := range []struct {
		query string
		want  []string
	}{
		{"draft", []string{"Member draft is unavailable."}},
		{"draft&spec_hash=" + requested, []string{"Member UI draft", "Authored definition", requested}},
		{"other", []string{"Unsupported definition authority."}},
		{"version", []string{"No exact definition hash was recorded."}},
		{"version&spec_hash=" + current, []string{"does not match the requested version."}},
		{"deployed", []string{"Select a runtime target"}},
		{"deployed&environment_slug=missing", []string{"The requested definition is missing."}},
		{"deployed&environment_slug=dev&spec_hash=" + requested, []string{"current deployment pointer differs", requested, "Recorded Git commit: abc1234", "Version created: 2026-03-01"}},
	} {
		t.Run(tc.query, func(t *testing.T) {
			resp, err := app.Test(httptest.NewRequestWithContext(t.Context(), "GET", "/?definition="+tc.query, nil))
			require.NoError(t, err)
			defer func() { _ = resp.Body.Close() }()
			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.Equal(t, 200, resp.StatusCode)
			require.Equal(t, "no-store", resp.Header.Get("Cache-Control"))
			for _, fragment := range tc.want {
				require.Contains(t, string(body), fragment)
			}
		})
	}
}
