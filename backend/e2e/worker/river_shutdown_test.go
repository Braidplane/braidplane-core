package worker_test

import (
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/backend"
	"github.com/Braidplane/braidplane-core/config"
	backendconfig "github.com/Braidplane/braidplane-core/config/backend"
	"github.com/Braidplane/braidplane-core/pkg/testutil/containerfixture"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
)

func TestMain(m *testing.M) { os.Exit(containerfixture.Run(m, "database")) }

type workerResourceObserver struct {
	backend.Distribution
	runtime   context.Context
	resources backend.Resources
}

func (o *workerResourceObserver) NewExtension(ctx context.Context, s backend.Services) (backend.Extension, error) {
	o.runtime = ctx
	return o.Distribution.NewExtension(ctx, s)
}

func (o *workerResourceObserver) bind(r backend.Resources) (backend.Distribution, error) {
	base, err := backend.NewCommunityDistribution(r)
	if err != nil {
		return nil, err
	}
	o.Distribution = base
	o.resources = r
	return o, nil
}

func clearWorkerOverrides(t *testing.T, typ reflect.Type) {
	t.Helper()
	for field := range typ.Fields() {
		if key := field.Tag.Get("env"); key != "" {
			t.Setenv(key, "")
		} else if field.Type.Kind() == reflect.Struct {
			clearWorkerOverrides(t, field.Type)
		}
	}
}

func isolatedWorkerConfig(t *testing.T) *backendconfig.Config {
	t.Helper()
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(key, "PG") {
			t.Setenv(key, "")
		}
	}
	db := e2edb.OpenIsolatedPostgresPool(t, "worker lifecycle").Config().ConnConfig
	clearWorkerOverrides(t, reflect.TypeFor[backendconfig.Config]())
	path := filepath.Join(t.TempDir(), "config.toml")
	require.NoError(t, os.WriteFile(path, nil, 0o600))
	cfg, err := backendconfig.LoadWithArgs(path, []string{"--encryption-key-hex=" + strings.Repeat("02", 32), "--execution-request-key-hex=" + strings.Repeat("03", 32)})
	require.NoError(t, err)
	cfg.Database.Host, cfg.Database.Port = db.Host, int(db.Port)
	cfg.Database.Database, cfg.Database.User, cfg.Database.Password = db.Database, db.User, db.Password
	cfg.Database.SSLMode = "disable"
	cfg.Execution.Backend = backendconfig.ExecutionBackendRiver
	cfg.Logging.Level = "none"
	cfg.Server.Host = "127.0.0.1"
	cfg.Server.DrainTimeout = config.NewDuration(2 * time.Second)
	return cfg
}

// This suite owns its test process so a real SIGTERM cannot interrupt other suites.
// Keep Run in process so Go records both startup and shutdown in the E2E profile.
func TestRiverWorkerDrainsAndReleasesResources(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	cfg := isolatedWorkerConfig(t)
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	addr := listener.Addr().String()
	cfg.Server.Port = listener.Addr().(*net.TCPAddr).Port
	require.NoError(t, listener.Close())

	// Guard the test binary if production signal registration regresses.
	guard := make(chan os.Signal, 1)
	signal.Notify(guard, syscall.SIGTERM)
	defer signal.Stop(guard)
	var observer workerResourceObserver
	process, err := os.FindProcess(os.Getpid())
	require.NoError(t, err)
	defer func() { _ = process.Release() }()
	var runErr error
	done := make(chan struct{})
	go func() {
		defer close(done)
		runErr = backend.Run(cfg, backend.ModeWorker, observer.bind)
	}()
	defer func() {
		select {
		case <-done:
			return
		default:
		}
		_ = process.Signal(syscall.SIGTERM)
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("worker still running during cleanup")
		}
	}()
	client := &http.Client{Timeout: time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	probe := func(path string, status int, fragment string) bool {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+addr+path, nil)
		if err != nil {
			return false
		}
		resp, err := client.Do(req)
		if err != nil {
			return false
		}
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(resp.Body)
		return err == nil && resp.StatusCode == status && strings.Contains(string(body), fragment)
	}
	startup := time.NewTimer(30 * time.Second)
	defer startup.Stop()
	for !probe("/readyz", http.StatusOK, "ready") {
		select {
		case <-done:
			t.Fatalf("worker stopped before readiness: %v", runErr)
		case <-startup.C:
			t.Fatal("worker never became ready")
		case <-time.After(50 * time.Millisecond):
		}
	}
	require.True(t, probe("/openapi.json", http.StatusNotFound, ""))
	require.NoError(t, process.Signal(syscall.SIGTERM))
	require.Eventually(t, func() bool { return probe("/readyz", http.StatusServiceUnavailable, "process draining") }, 2*time.Second, 25*time.Millisecond)
	require.True(t, probe("/healthz", http.StatusOK, ""))
	select {
	case <-done:
		require.NoError(t, runErr)
	case <-time.After(30 * time.Second):
		t.Fatal("worker did not stop after SIGTERM")
	}
	require.NotNil(t, observer.runtime)
	require.ErrorIs(t, observer.runtime.Err(), context.Canceled)
	require.Zero(t, observer.resources.Pool.Stat().TotalConns())
	rebound, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", addr)
	require.NoError(t, err)
	require.NoError(t, rebound.Close())
}

func TestExecutionPollerReleasesPoolOnListenFailure(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	cfg := isolatedWorkerConfig(t)
	cfg.Execution.Backend = backendconfig.ExecutionBackendPoller
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	defer func() { require.NoError(t, listener.Close()) }()
	cfg.Server.Port = listener.Addr().(*net.TCPAddr).Port
	var observer workerResourceObserver
	err = backend.Run(cfg, backend.ModeExecutor, observer.bind)
	require.ErrorIs(t, err, syscall.EADDRINUSE)
	require.Nil(t, observer.runtime)
	require.Zero(t, observer.resources.Pool.Stat().TotalConns())
}
