package server

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/config"
	frontendconfig "github.com/Braidplane/braidplane-core/config/frontend"
	"github.com/Braidplane/braidplane-core/frontend"
	"github.com/gofiber/fiber/v3"
	"github.com/stretchr/testify/require"
)

// Run installs process-wide signal handlers, flags and telemetry providers.
// Keep those and the interrupt confined to a fresh copy of the test binary.
func TestStandaloneFrontendLifecycle(t *testing.T) {
	if os.Getenv("FRONTEND_LIFECYCLE_CHILD") != "yes" {
		binary, err := os.Executable()
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, binary, "-test.run=^TestStandaloneFrontendLifecycle$", "-test.v")
		// Let go test aggregate the child's counters with this package.
		if dir := os.Getenv("GOCOVERDIR"); testing.CoverMode() != "" && dir != "" {
			cmd.Args = append(cmd.Args, "-test.gocoverdir="+dir)
		}
		cmd.Dir = t.TempDir()
		cmd.Env = []string{"FRONTEND_LIFECYCLE_CHILD=yes", "HOME=" + cmd.Dir, "GOCOVERDIR=" + os.Getenv("GOCOVERDIR")}
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", output)
		require.Contains(t, string(output), "server shutdown complete")
		return
	}
	t.Chdir(t.TempDir())
	t.Run("initialization failures", checkFrontendInitialization)
	t.Run("interrupt after readiness", checkFrontendInterrupt)
}

func checkFrontendInitialization(t *testing.T) {
	factory := func(string) (frontend.RoutePresentation, error) { return frontend.CommunityPresentation{}, nil }
	configure := func(*frontend.Router) {}
	require.ErrorContains(t, Run(factory), "failed to load config")
	require.ErrorContains(t, RunWithConfig(nil, factory, configure), "configuration and presentation are required")
	cfg := &frontendconfig.Config{Database: config.DefaultDatabaseConfig(), BackendAPIURL: "http://backend.test"}
	cfg.Logging.File = filepath.Join("missing", "log")
	require.NoError(t, os.WriteFile("missing", nil, 0o600))
	require.ErrorContains(t, RunWithConfig(cfg, factory, configure), "failed to setup frontend logger")
	cfg.Logging.File = ""
	cfg.Database.Port = -1
	require.ErrorContains(t, RunWithConfig(cfg, factory, configure), "failed to initialize database pool")
	cfg.Database.Host = "127.0.0.1"
	cfg.Database.MinConns = 0
	cfg.Database.MaxConns = 1
	cfg.Server.Host = "127.0.0.1"
	cfg.Database.Port = frontendSessionDatabase(t, false)
	cfg.BackendAPIURL = "http://localhost:0"
	require.ErrorContains(t, RunWithConfig(cfg, factory, configure), "points to the standalone frontend")
	cfg.BackendAPIURL = "http://backend.test/"
	cfg.Database.Port = frontendSessionDatabase(t, false)
	require.ErrorContains(t, RunWithConfig(cfg, func(origin string) (frontend.RoutePresentation, error) {
		require.Equal(t, "http://backend.test", origin)
		return nil, os.ErrInvalid
	}, configure), "failed to initialize frontend route presentation")
	cfg.Database.Port = frontendSessionDatabase(t, false)
	cfg.Server.StaticCacheMaxAge = ^uint(0)
	require.ErrorContains(t, RunWithConfig(cfg, factory, configure), "exceeds int range")
	cfg.Server.StaticCacheMaxAge = 0
	cfg.Database.Port = frontendSessionDatabase(t, false)
	cfg.MCPOAuth.Enabled = true
	require.ErrorContains(t, RunWithConfig(cfg, factory, configure), "mcp_oauth requires a valid frontend_url")
	cfg.Database.Port = frontendSessionDatabase(t, false)
	cfg.FrontendURL = "https://frontend.test"
	occupied, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { _ = occupied.Close() }()
	cfg.Server.Port = occupied.Addr().(*net.TCPAddr).Port
	require.ErrorIs(t, RunWithConfig(cfg, factory, configure), syscall.EADDRINUSE)
}

type listeningPresentation struct {
	frontend.CommunityPresentation
	listening chan string
}

func (p listeningPresentation) RegisterPublicRoutes(app *fiber.App, host frontend.ManagedHost) {
	p.CommunityPresentation.RegisterPublicRoutes(app, host)
	app.Hooks().OnListen(func(data fiber.ListenData) error {
		p.listening <- net.JoinHostPort(data.Host, data.Port)
		return nil
	})
}

func checkFrontendInterrupt(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/readyz" {
			http.NotFound(w, r)
		}
	}))
	defer backend.Close()
	settings := fmt.Sprintf(`backend_api_url = %q
[frontend_server]
host = "127.0.0.1"
port = 0
shutdown_timeout = "3s"
[database]
host = "127.0.0.1"
port = %d
min_conns = 0
max_conns = 1
password = "synthetic"
[logging]
frontend_file = ""
level = "info"
[metrics]
enabled = true
`, backend.URL, frontendSessionDatabase(t, true))
	require.NoError(t, os.WriteFile("config.toml", []byte(settings), 0o600))
	listening := make(chan string, 1)
	stopped := make(chan error, 1)
	go func() {
		stopped <- Run(func(string) (frontend.RoutePresentation, error) {
			return listeningPresentation{listening: listening}, nil
		})
	}()
	var addr string
	select {
	case addr = <-listening:
	case err := <-stopped:
		t.Fatalf("frontend stopped before listening: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("frontend did not listen")
	}
	client := http.Client{Timeout: 3 * time.Second}
	for _, path := range []string{"/readyz", "/metrics"} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+addr+path, nil)
		require.NoError(t, err)
		resp, err := client.Do(req)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.NotEmpty(t, resp.Header.Get(fiber.HeaderXRequestID))
	}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+addr+"/auth/session-status", nil)
	require.NoError(t, err)
	req.AddCookie(&http.Cookie{Name: "__Host-session_id", Value: "synthetic-session"})
	resp, err := client.Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusUnauthorized, resp.StatusCode)
	require.Equal(t, "1", resp.Header.Get("X-Braidplane-Session-Ended"))
	require.Empty(t, resp.Header.Get("X-Braidplane-Session-Expiry"))

	process, err := os.FindProcess(os.Getpid())
	require.NoError(t, err)
	require.NoError(t, process.Signal(os.Interrupt))
	select {
	case err := <-stopped:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("frontend did not shut down")
	}
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", addr)
	require.NoError(t, err)
	require.NoError(t, listener.Close())
}
