package backend

import (
	"context"
	"encoding/hex"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/config"
	backendconfig "github.com/Braidplane/braidplane-core/config/backend"
	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/postgres/pipelineruns"
	"github.com/Braidplane/braidplane-core/service/admissionsvc"
)

func TestWorkerRejectsInvalidDependenciesBeforeServing(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(*backendconfig.Config)
		want  string
	}{
		{"connector allowlist", func(c *backendconfig.Config) { c.Connectors.Enabled = []string{"unregistered"} }, "unknown enabled connector"},
		{"broker timeout", func(c *backendconfig.Config) { c.Execution.RequestTimeout = config.NewDuration(0) }, "execution request timeout must be positive"},
		{"execution capacity", func(c *backendconfig.Config) { c.Worker.ExecutionMaxWorkers = 0 }, "execution River queue max workers must be positive"},
		{"query limits", func(c *backendconfig.Config) { c.ExecutionLimits.StreamMaxRows = -1 }, "execution_limits.stream_max_rows must be greater than or equal to 0"},
		{"queue capacity", func(c *backendconfig.Config) { c.Worker.EmailMaxWorkers = 0 }, "max workers must be greater than 0"},
		{"mail endpoint", func(c *backendconfig.Config) { c.SMTP.Host = "mail.example.test" }, "failed to initialize email service"},
		{"partial GitHub App", func(c *backendconfig.Config) { c.GitHubProof.AppID = 1 }, "GitHub App provider configuration must be complete"},
		{"installation origin", func(c *backendconfig.Config) { c.GitHubProof.InstallationURL = "https://invalid.example.test/install" }, "GitHub App connection dependencies are invalid"},
		{"webhook origin", func(c *backendconfig.Config) { c.FrontendURL = "relative" }, "GitLab Proof webhook dependencies are invalid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := isolatedBackendStartupConfig(t)
			cfg.Execution.Backend = backendconfig.ExecutionBackendRiver
			stubBackendStartupPostgres(t, cfg, false)
			tc.setup(cfg)
			require.ErrorContains(t, Run(cfg, ModeWorker, NewCommunityDistribution), tc.want)
		})
	}
}

func TestWorkerFailsBeforeDatabaseWhenLogCannotOpen(t *testing.T) {
	cfg := isolatedBackendStartupConfig(t)
	cfg.Logging.Level = "info"
	cfg.Logging.File = t.TempDir()
	cfg.Database.Host = "127.0.0.1"
	cfg.Database.Port = 65536
	require.ErrorContains(t, Run(cfg, ModeWorker, NewCommunityDistribution), "failed to create rotating writer")
}

func TestWorkerRejectsMalformedApplicationKey(t *testing.T) {
	cfg := isolatedBackendStartupConfig(t)
	stubBackendStartupPostgres(t, cfg, false)
	cfg.Security.EncryptionKeyHex = "zz"
	var invalid hex.InvalidByteError
	require.ErrorAs(t, Run(cfg, ModeWorker, NewCommunityDistribution), &invalid)
	require.Equal(t, hex.InvalidByteError('z'), invalid)
}

func TestWorkerRejectsMissingRotationKey(t *testing.T) {
	cfg := isolatedBackendStartupConfig(t)
	stubBackendStartupPostgres(t, cfg, false)
	cfg.Security.CredentialCurrentKeyID = "absent"
	require.ErrorIs(t, Run(cfg, ModeWorker, NewCommunityDistribution), crypto.ErrCredentialKeyring)
}

type workerPolicyFailure struct {
	communityDistribution
	stage   string
	failure error
	runtime context.Context
}

func (d *workerPolicyFailure) ConnectorRegistrations() []connector.Registration {
	if d.stage == "duplicate connector" {
		return []connector.Registration{{ID: model.DataSourceTypePostgres}}
	}
	return nil
}

func (d *workerPolicyFailure) WrapDataSources(repo datasources.Repository) (datasources.Repository, error) {
	if d.stage == "sources" {
		return nil, d.failure
	}
	return repo, nil
}

func (d *workerPolicyFailure) WrapPipelineRuns(repo pipelineruns.Repository) (pipelineruns.Repository, error) {
	if d.stage == "runs" {
		return nil, d.failure
	}
	return repo, nil
}

func (d *workerPolicyFailure) WrapAdmission(s admissionsvc.Service) (admissionsvc.Service, error) {
	if d.stage == "admission" {
		return nil, d.failure
	}
	return s, nil
}

func (d *workerPolicyFailure) NewExtension(ctx context.Context, _ Services) (Extension, error) {
	d.runtime = ctx
	return nil, d.failure
}

func TestWorkerPolicyFailureClosesPool(t *testing.T) {
	failure := xerror.Unexpected().Detail("policy unavailable")
	// A distribution can omit a required dependency without returning an error.
	for _, tc := range []struct {
		stage string
		cause error
		want  string
	}{
		{"factory", failure, "initialize backend distribution"},
		{"factory", nil, "backend distribution is required"},
		{"duplicate connector", nil, "duplicate connector ID"},
		{"sources", failure, "initialize distribution data source repository"},
		{"runs", failure, "initialize distribution pipeline run repository"},
		{"admission", failure, "policy unavailable"},
		{"admission", nil, "organization admission service is required"},
		{"extension", failure, "initialize backend distribution services"},
		{"extension", nil, "backend distribution extension is required"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			cfg := isolatedBackendStartupConfig(t)
			stubBackendStartupPostgres(t, cfg, false)
			d := &workerPolicyFailure{stage: tc.stage, failure: tc.cause}
			err := Run(cfg, ModeWorker, func(r Resources) (Distribution, error) {
				d.resources = r
				if tc.stage == "factory" {
					return nil, d.failure
				}
				return d, nil
			})
			require.ErrorContains(t, err, tc.want)
			if tc.cause != nil {
				require.ErrorIs(t, err, tc.cause)
			}
			require.Zero(t, d.resources.Pool.Stat().TotalConns())
			if tc.stage == "extension" {
				require.NotNil(t, d.runtime)
				require.ErrorIs(t, d.runtime.Err(), context.Canceled)
			}
		})
	}
}

func TestWorkerCLIUsesLocalConfigWhenPathUnset(t *testing.T) {
	isolatedBackendStartupConfig(t)
	t.Chdir(t.TempDir())
	t.Setenv("CONFIG_PATH", "")
	require.ErrorContains(t, RunCLI([]string{"worker"}, io.Discard, io.Discard), "open config.toml")
}

func TestWorkerRejectsIncompatibleRolesBeforeOpeningPool(t *testing.T) {
	cfg := isolatedBackendStartupConfig(t)
	cfg.Execution.Backend = backendconfig.ExecutionBackendRiver
	require.ErrorContains(t, Run(cfg, ModeExecutor, NewCommunityDistribution), "executor runtime requires execution.backend=poller")
	_, err := NewCommunityDistribution(Resources{Config: cfg})
	require.ErrorContains(t, err, "Community runtime resources are required")
}
