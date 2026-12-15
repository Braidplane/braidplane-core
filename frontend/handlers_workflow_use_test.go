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

func TestWorkflowReviewForm(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if handleTestAdminRolePermissions(w, r) {
			return
		}
		switch r.URL.Path {
		case "/api/organizations/acme-hq/members":
			writeJSON(w, `{"members":[{"user_slug":"alice"}]}`)
			return
		case "/api/organizations/acme-hq/api-keys":
			writeJSON(w, `{"api_keys":[{"slug":"exporter"}]}`)
			return
		case "/api/organizations/acme-hq/projects/ops/environments/prod/pipeline-triggers":
			writeJSON(w, `{"pipeline_triggers":[{"slug":"daily","pipeline_slug":"report","enabled":true,"schedule":{"timezone":"UTC"},"version_policy":{"mode":"latest_deployed"}}]}`)
			return
		}
		assert.Equal(t, "/api/organizations/acme-hq/projects/ops/pipelines/report/workflow-use", r.URL.Path)
		assert.Equal(t, "POST", r.Method)
		var body api.WorkflowUseRequest
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, "prod", body.Environment)
		assert.Equal(t, "daily", *body.Trigger)
		assert.Nil(t, body.DestinationOperator)
		assert.Nil(t, body.ExpiresAt)
		assert.Equal(t, []string{"member/alice", "api-key/exporter"}, *body.Readers)
		if body.Decision == "review" {
			writeJSON(w, `{"status":"review","summary":"Sheet <sales>","review_token":"reviewed"}`)
			return
		}
		assert.Equal(t, "reviewed", *body.ReviewToken)
		writeJSON(w, `{"status":"approve","summary":"","review_token":""}`)
	}))
	defer backend.Close()
	router, err := newHandlerTestRouter(backend.URL, slog.New(slog.DiscardHandler), session.NewStore())
	require.NoError(t, err)
	app := fiber.New()
	path := "/orgs/acme-hq/projects/ops/pipelines/report/workflow-use"
	app.Post("/orgs/:slug/projects/:projectSlug/pipelines/:pipelineSlug/workflow-use", router.handleWorkflowUse)
	form := url.Values{"environment": {"prod"}, "trigger": {"daily"}, "purpose": {"sales-report"}, "readers": {"member/alice", "api-key/exporter"}}
	submit := func(action string) string {
		t.Helper()
		form.Set("decision", action)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		res, err := app.Test(req)
		require.NoError(t, err)
		defer func() { _ = res.Body.Close() }()
		data, err := io.ReadAll(res.Body)
		require.NoError(t, err)
		return string(data)
	}
	edit := submit("edit")
	require.Contains(t, edit, `type="checkbox"`)
	require.Contains(t, edit, `value="member/alice"`)
	require.Contains(t, edit, `value="api-key/exporter"`)
	require.Contains(t, edit, `daily (UTC)`)
	review := submit("review")
	require.Contains(t, review, "Sheet &lt;sales&gt;")
	require.Contains(t, review, `value="reviewed"`)
	require.Contains(t, review, `value="daily"`)
	form.Set("token", "reviewed")
	require.Contains(t, submit("approve"), "Data use approved")
}
