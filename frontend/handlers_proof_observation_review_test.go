package frontend

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/gofiber/fiber/v3"
	"github.com/gofiber/fiber/v3/middleware/session"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestProofObservationReviewRendersExactTargetAndRequiresCSRFToConfirm(t *testing.T) {
	t.Parallel()
	const review = "/orgs/acme/projects/ops/environments/prod/proof-observation-reviews/observation-example"
	const backendPath = "/api/organizations/acme/projects/ops/environments/prod/proof-observation-reviews/observation-example"
	var confirmations atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if handleTestAdminRolePermissions(w, r) {
			return
		}
		switch r.URL.Path {
		case "/api/organizations":
			writeJSON(w, `{"organizations":[{"name":"Acme","slug":"acme","member_role":"admin"}],"has_more":false}`)
			return
		case "/api/organizations/acme/authorization/permissions":
			writeJSON(w, `{"slug":"admin","name":"Admin","permissions":[{"resource":"*","action":"*"}]}`)
			return
		case backendPath:
		default:
			t.Logf("unexpected fixture route %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		assert.NotEmpty(t, r.Header.Get("Cookie"))
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost {
			confirmations.Add(1)
			_, _ = w.Write([]byte(`{"slug":"observation-example","state":"finished"}`))
			return
		}
		_, _ = w.Write([]byte(`{"candidate":{"project_slug":"ops","environment_slug":"prod","head_sha":"synthetic-head"},"operation":"postgres.table_metadata","data_source_slug":"warehouse","target":{"connector_type":"postgres","table":"customer_orders"},"expires_at":"2026-12-08T06:00:00Z","max_requests":1,"max_rows":100,"max_bytes":4096,"timeout_seconds":5}`))
	}))
	t.Cleanup(backend.Close)
	store := session.NewStore()
	router, err := newHandlerTestRouter(backend.URL, slog.New(slog.DiscardHandler), store)
	require.NoError(t, err)
	app := fiber.New()
	registerTestSessionRoute(app, store)
	router.RegisterRoutes(app, CommunityPresentation{})
	cookie := getAuthenticatedSessionCookie(t, app)

	call := func(method string, withCSRF bool, expectedStatus int) string {
		t.Helper()
		req := httptest.NewRequestWithContext(t.Context(), method, review, nil)
		req.Header.Set("Cookie", cookie)
		if withCSRF {
			addCSRFToken(t, app, req)
		}
		resp, err := app.Test(req)
		require.NoError(t, err)
		defer func() { require.NoError(t, resp.Body.Close()) }()
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.Equal(t, expectedStatus, resp.StatusCode, "%s", body)
		return string(body)
	}
	html := call(http.MethodGet, true, http.StatusOK)
	for _, field := range []string{"Confirm observation", "customer_orders", "synthetic-head", "4096 bytes"} {
		require.Contains(t, html, field)
	}
	require.NotContains(t, html, "intent_token")
	call(http.MethodPost, false, http.StatusForbidden)
	require.Zero(t, confirmations.Load())
	require.Contains(t, call(http.MethodPost, true, http.StatusOK), "Confirmed observation observation-example")
	require.EqualValues(t, 1, confirmations.Load())
}
