package server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/gofiber/fiber/v3"
	"github.com/stretchr/testify/require"
)

func TestBackendReadinessTracksRecovery(t *testing.T) {
	t.Parallel()
	var status atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.RequestURI != "/readyz" {
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(int(status.Load()))
	}))
	defer upstream.Close()
	probe := newFrontendBackendReadinessProbe(upstream.URL + "///")
	app := fiber.New()
	registerFrontendProbeRoutes(app, frontendProbeRoutesConfig{
		DatabaseCheck: func(context.Context) error { return nil },
		BackendCheck:  probe.Check,
	})
	for _, code := range []int{http.StatusOK, http.StatusServiceUnavailable, http.StatusNoContent, http.StatusOK} {
		status.Store(int32(code))
		resp := doFrontendProbeRequest(t, app, http.MethodGet, "/readyz")
		body := decodeFrontendProbeResponse(t, resp)
		require.NoError(t, resp.Body.Close())
		if code == http.StatusOK {
			require.Equal(t, http.StatusOK, resp.StatusCode)
			require.Equal(t, "ready", body.Status)
			require.Equal(t, frontendProbeCheckResponse{Status: "ok"}, body.Checks["backend"])
		} else {
			require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
			require.Equal(t, "not_ready", body.Status)
			require.Equal(t, frontendProbeCheckResponse{Status: "error", Error: "backend not ready"}, body.Checks["backend"])
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, probe.Check(ctx), context.Canceled)
}

func TestBackendReadinessRequiresDependencies(t *testing.T) {
	t.Parallel()
	var probe *frontendBackendReadinessProbe
	require.ErrorContains(t, probe.Check(t.Context()), "backend readiness probe is required")
	require.ErrorContains(t, newFrontendBackendReadinessProbe("http://[invalid").Check(t.Context()), "create backend readiness request")
	app := fiber.New()
	registerFrontendProbeRoutes(app, frontendProbeRoutesConfig{})
	resp := doFrontendProbeRequest(t, app, http.MethodGet, "/readyz")
	body := decodeFrontendProbeResponse(t, resp)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
	require.Equal(t, "database unavailable", body.Checks["database"].Error)
	require.Equal(t, "backend not ready", body.Checks["backend"].Error)
}

func TestStartupProxyOriginDefaults(t *testing.T) {
	t.Parallel()
	require.ErrorContains(t, validateBackendProxyTarget("http://localhost", "0.0.0.0:80"), "points to")
	require.ErrorContains(t, validateBackendProxyTarget("https://[::1]", "127.0.0.1:443"), "points to")
	require.ErrorContains(t, validateBackendProxyTarget("custom://backend.test", ":443"), "missing URL port")
	require.NoError(t, validateBackendProxyTarget("https://backend.test", ":443"))
}
