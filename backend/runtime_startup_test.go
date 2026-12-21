package backend

import (
	"context"
	"io"
	"log"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"

	"github.com/Braidplane/braidplane-core/config"
	backendconfig "github.com/Braidplane/braidplane-core/config/backend"
)

func isolatedBackendStartupConfig(t *testing.T) *backendconfig.Config {
	t.Helper()
	// Load real defaults without inheriting operator credentials or exporters.
	clearBackendStartupEnv(t, reflect.TypeFor[backendconfig.Config]())
	// pgx also reads libpq settings outside the backend config loader.
	for _, entry := range os.Environ() {
		key, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(key, "PG") {
			t.Setenv(key, "")
		}
	}
	writer, flags := log.Writer(), log.Flags()
	logger, provider, propagator := slog.Default(), otel.GetTracerProvider(), otel.GetTextMapPropagator()
	t.Cleanup(func() {
		slog.SetDefault(logger)
		// Restoring slog's default handler leaves the standard logger redirected.
		log.SetOutput(writer)
		log.SetFlags(flags)
		otel.SetTracerProvider(provider)
		otel.SetTextMapPropagator(propagator)
	})
	path := filepath.Join(t.TempDir(), "config.toml")
	require.NoError(t, os.WriteFile(path, nil, 0o600))
	t.Setenv("CONFIG_PATH", path)
	cfg, err := backendconfig.LoadWithArgs(path, []string{"--encryption-key-hex=" + strings.Repeat("02", 32), "--execution-request-key-hex=" + strings.Repeat("03", 32)})
	require.NoError(t, err)
	cfg.Logging.Level = "none"
	cfg.Server.Host = "127.0.0.1"
	cfg.Server.Port = 65536
	return cfg
}

func clearBackendStartupEnv(t *testing.T, typ reflect.Type) {
	for field := range typ.Fields() {
		if key := field.Tag.Get("env"); key != "" {
			t.Setenv(key, "")
		} else if field.Type.Kind() == reflect.Struct {
			clearBackendStartupEnv(t, field.Type)
		}
	}
}

type runtimeContextRecorder struct {
	Distribution
	runtime context.Context
}

func (d *runtimeContextRecorder) NewExtension(ctx context.Context, services Services) (Extension, error) {
	d.runtime = ctx
	return d.Distribution.NewExtension(ctx, services)
}

func TestBackendStartupRoleFailuresCancelRuntime(t *testing.T) {
	for _, tc := range []struct {
		mode Mode
		want string
	}{
		{ModeServiceCommand, "Community has no distribution service command"},
		{ModeAPI, "invalid port"},
		{ModeWorker, "failed to start River queue client"},
		{ModeExecutor, "preflight execution request poller"},
	} {
		t.Run(tc.mode.String(), func(t *testing.T) {
			cfg := isolatedBackendStartupConfig(t)
			cfg.Execution.Backend = backendconfig.ExecutionBackendPoller
			stubBackendStartupPostgres(t, cfg, false)
			var dist runtimeContextRecorder
			err := Run(cfg, tc.mode, func(r Resources) (Distribution, error) {
				base, err := NewCommunityDistribution(r)
				if err != nil {
					return nil, err
				}
				dist.Distribution = base
				return &dist, nil
			})
			require.ErrorContains(t, err, tc.want)
			if tc.mode == ModeAPI {
				var op *net.OpError
				require.ErrorAs(t, err, &op)
			}
			if tc.mode == ModeExecutor {
				require.Nil(t, dist.runtime)
			} else {
				require.NotNil(t, dist.runtime)
				require.ErrorIs(t, dist.runtime.Err(), context.Canceled)
			}
		})
	}
}

func TestBackendStartupRejectsDirtyLedgerBeforeKeySetup(t *testing.T) {
	cfg := isolatedBackendStartupConfig(t)
	stubBackendStartupPostgres(t, cfg, true)
	cfg.Security.EncryptionKeyHex = "invalid"
	err := Run(cfg, ModeAPI, NewCommunityDistribution)
	require.ErrorContains(t, err, "migration preflight failed")
	require.ErrorContains(t, err, "is dirty")
}

func TestBackendStartupCLISeparatesConfigFlagsFromRoles(t *testing.T) {
	t.Setenv("CONFIG_PATH", filepath.Join(t.TempDir(), "absent.toml"))
	for _, mode := range []Mode{ModeAPI, ModeWorker, ModeExecutor} {
		args := []string{"--worker-job-timeout=5m", mode.String(), "--worker-email-max-workers=7"}
		selected, flags, exited, err := parseBackendCommand(args, io.Discard, io.Discard)
		require.NoError(t, err)
		require.False(t, exited)
		require.Equal(t, mode, selected)
		require.Equal(t, []string{args[0], args[2]}, flags)
		require.ErrorContains(t, RunCLI(args, io.Discard, io.Discard), "failed to read config file")
	}
}

func TestBackendStartupRiverWorkerRequiresProcessorPreflight(t *testing.T) {
	cfg := isolatedBackendStartupConfig(t)
	cfg.Execution.Backend = backendconfig.ExecutionBackendRiver
	stubBackendStartupPostgres(t, cfg, false)
	err := Run(cfg, ModeWorker, NewCommunityDistribution)
	require.ErrorContains(t, err, "preflight River execution processor")
	require.ErrorContains(t, err, "outside bootstrap fixture")
}

func TestBackendStartupConfiguredAPIReachesListen(t *testing.T) {
	cfg := isolatedBackendStartupConfig(t)
	stubBackendStartupPostgres(t, cfg, false)
	cfg.Execution.Backend = backendconfig.ExecutionBackendRiver
	cfg.FrontendURL = "https://core.example.test"
	cfg.MCPOAuth.Enabled = true
	cfg.ProofObservations.Enabled = true
	cfg.ProofObservations.EvidenceKeyHex = strings.Repeat("04", 32)
	callback := cfg.FrontendURL + "/provider-connectors/"
	cfg.GoogleWorkspace = backendconfig.GoogleWorkspaceConfig{OAuthClientID: "workspace", OAuthClientSecret: "synthetic", OAuthRedirectURI: callback + "google_workspace/callback"}
	cfg.BigQuery = backendconfig.BigQueryConfig{OAuthClientID: "bigquery", OAuthClientSecret: "synthetic", OAuthRedirectURI: callback + "bigquery/callback"}
	cfg.Slack = backendconfig.SlackConfig{OAuthClientID: "slack", OAuthClientSecret: "synthetic", OAuthRedirectURI: callback + "slack/callback"}
	cfg.Stripe = backendconfig.StripeConfig{TestInstallURL: "https://marketplace.stripe.com/oauth/v2/authorize?client_id=synthetic", TestDeveloperKey: "rk_test_synthetic", TestRedirectURI: callback + "stripe_test/callback"}
	cfg.HubSpot.OAuthClientID, cfg.HubSpot.OAuthClientSecret, cfg.HubSpot.OAuthRedirectURI = "hubspot", "synthetic", callback+"hubspot/callback"
	cfg.GitLab.OAuthClientID, cfg.GitLab.OAuthClientSecret, cfg.GitLab.OAuthRedirectURI = "gitlab", "synthetic", callback+"gitlab/callback"
	// The invalid port must be the first failure, after optional routes are wired.
	var op *net.OpError
	require.ErrorAs(t, Run(cfg, ModeAPI, NewCommunityDistribution), &op)
	require.Equal(t, "listen", op.Op)
}

func TestBackendStartupRejectsInvalidRoleDependencies(t *testing.T) {
	for _, tc := range []struct {
		name      string
		mode      Mode
		configure func(*backendconfig.Config)
		want      string
	}{
		{"executor encoding", ModeExecutor, func(c *backendconfig.Config) { c.Security.ExecutionRequestKeyHex = "zz" }, "decode execution request key"},
		{"executor length", ModeExecutor, func(c *backendconfig.Config) { c.Security.ExecutionRequestKeyHex = "01" }, "initialize execution request cipher"},
		{"executor timeout", ModeExecutor, func(c *backendconfig.Config) { c.Execution.RequestTimeout = config.NewDuration(0) }, "execution request timeout must be positive"},
		{"executor concurrency", ModeExecutor, func(c *backendconfig.Config) { c.ExecutionLimits.ConnectorConcurrencyPerDataSource = 0 }, "execution concurrency must be positive"},
		{"application key", ModeAPI, func(c *backendconfig.Config) { c.Security.EncryptionKeyHex = "01" }, "initialize AES256 encrypter"},
		{"reused key", ModeAPI, func(c *backendconfig.Config) { c.Security.ExecutionRequestKeyHex = c.Security.EncryptionKeyHex }, "must differ"},
		{"Workspace", ModeAPI, func(c *backendconfig.Config) { c.GoogleWorkspace.OAuthClientID = "incomplete" }, "configure Google Workspace OAuth provider"},
		{"HubSpot", ModeAPI, func(c *backendconfig.Config) { c.HubSpot.OAuthClientID = "incomplete" }, "configure HubSpot OAuth provider"},
		{"GitLab", ModeAPI, func(c *backendconfig.Config) { c.GitLab.OAuthClientID = "incomplete" }, "configure GitLab OAuth provider"},
		{"Slack", ModeAPI, func(c *backendconfig.Config) { c.Slack.OAuthClientID = "incomplete" }, "configure Slack OAuth provider"},
		{"Stripe", ModeAPI, func(c *backendconfig.Config) { c.Stripe.TestInstallURL = "https://core.example.test" }, "configure Stripe OAuth provider"},
		{"BigQuery", ModeAPI, func(c *backendconfig.Config) { c.BigQuery.OAuthClientID = "incomplete" }, "configure BigQuery OAuth provider"},
		{"evidence", ModeAPI, func(c *backendconfig.Config) {
			c.ProofObservations.Enabled = true
			c.ProofObservations.EvidenceKeyHex = "ff"
		}, "invalid Proof evidence key"},
		{"queue timing", ModeWorker, func(c *backendconfig.Config) { c.Worker.RescueStuckJobsAfter = c.Worker.JobTimeout }, "queue rescue delay"},
		{"OIDC", ModeAPI, func(c *backendconfig.Config) { c.Auth.GoogleClientID = "incomplete" }, "failed to initialize Google OIDC service"},
		{"insecure cookies", ModeAPI, func(c *backendconfig.Config) { c.MCPOAuth.Enabled = true; c.Session.CookieSecure = false }, "requires session.cookie_secure"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := isolatedBackendStartupConfig(t)
			cfg.Execution.Backend = backendconfig.ExecutionBackendPoller
			stubBackendStartupPostgres(t, cfg, false)
			tc.configure(cfg)
			require.ErrorContains(t, Run(cfg, tc.mode, NewCommunityDistribution), tc.want)
		})
	}
}

func TestBackendStartupCLIRejectsInvalidDatabaseSettingsByRole(t *testing.T) {
	cfg := isolatedBackendStartupConfig(t)
	args := []string{"api", "--log-level=none", "--db-host=127.0.0.1", "--db-port=65536", "--encryption-key-hex=" + cfg.Security.EncryptionKeyHex, "--execution-request-key-hex=" + cfg.Security.ExecutionRequestKeyHex}
	require.ErrorContains(t, RunCLI(args, io.Discard, io.Discard), "failed to initialize database pool")
	args[0] = "executor"
	require.ErrorContains(t, RunCLI(args, io.Discard, io.Discard), "database.host must not use a local")
}

type serviceCommandDistribution struct {
	communityDistribution
	command *serviceCommandRecorder
}

func (d serviceCommandDistribution) NewExtension(_ context.Context, s Services) (Extension, error) {
	d.command.services = s
	return d.command, nil
}

type serviceCommandRecorder struct {
	communityExtension
	services Services
	runCtx   context.Context
}

func (c *serviceCommandRecorder) RunCommand(ctx context.Context, _ func() error) error {
	c.runCtx = ctx
	return ctx.Err()
}

func TestBackendStartupServiceCommandReleasesResourcesWithoutHTTP(t *testing.T) {
	cfg := isolatedBackendStartupConfig(t)
	stubBackendStartupPostgres(t, cfg, false)
	command := &serviceCommandRecorder{}
	err := Run(cfg, ModeServiceCommand, func(r Resources) (Distribution, error) {
		return serviceCommandDistribution{communityDistribution{resources: r}, command}, nil
	})
	require.NoError(t, err)
	require.NotNil(t, command.runCtx)
	require.ErrorIs(t, command.runCtx.Err(), context.Canceled)
	require.Same(t, cfg, command.services.Config)
	require.NotNil(t, command.services.Authorization)
	require.NotNil(t, command.services.Queue)
	require.NotNil(t, command.services.Pipelines)
	require.Zero(t, command.services.Pool.Stat().TotalConns())
}
