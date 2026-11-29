package e2e

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
)

func TestArtifactHandoffOperatorCLI(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	pool := e2edb.OpenIsolatedPostgresPool(t, "operator artifact handoff")
	ctx := t.Context()
	binary := filepath.Join(t.TempDir(), "braidplane-admin")
	build := exec.CommandContext(ctx, "bash", "../../scripts/go-toolchain.sh", "build", "-o", binary, "../../cmd/admin")
	output, err := build.CombinedOutput()
	require.NoError(t, err, "%s", output)
	cfg := pool.Config().ConnConfig
	configPath := filepath.Join(t.TempDir(), "config.toml")
	require.NoError(t, os.WriteFile(configPath, nil, 0o600))
	t.Setenv("CONFIG_PATH", configPath)
	t.Setenv("DEPLOYMENT_PROFILE", "")
	t.Setenv("DB_HOST", cfg.Host)
	t.Setenv("DB_PORT", strconv.Itoa(int(cfg.Port)))
	t.Setenv("DB_USER", cfg.User)
	t.Setenv("DB_PASSWORD", cfg.Password)
	t.Setenv("DB_DATABASE", cfg.Database)
	t.Setenv("DB_SSL_MODE", "disable")

	check := func(want string, args ...string) {
		t.Helper()
		var stdout, stderr bytes.Buffer
		command := exec.CommandContext(ctx, binary, append([]string{"artifact-handoff"}, args...)...)
		command.Stdout, command.Stderr = &stdout, &stderr
		require.NoError(t, command.Run(), "%s", stderr.String())
		require.Equal(t, want+"\n", stdout.String())
		require.Empty(t, stderr.String())
	}
	check("artifact handoff disabled", "status")
	_, err = pool.Exec(ctx, `WITH org AS (
        INSERT INTO organizations (slug,name) VALUES ('fixture','Fixture') RETURNING id
    ), project AS (
        INSERT INTO projects (organization_id,slug,name) SELECT id,'example','Example' FROM org RETURNING id
    ), environment AS (
        INSERT INTO environments (organization_id,slug,name) SELECT id,'test','Test' FROM org RETURNING id
    ), pe AS (
        INSERT INTO project_environments (organization_id,project_id,environment_id)
        SELECT org.id,project.id,environment.id FROM org,project,environment RETURNING id
    ), spec AS (
        INSERT INTO pipeline_specs (project_id,slug,spec_jsonb,source_path,source_ref,last_applied_commit)
        SELECT id,'exports','{}','pipelines/exports.yaml','refs/heads/main',repeat('a',40) FROM project RETURNING id
    ), ref AS (
        INSERT INTO data_source_refs (slug,name,data_source_type,required_capabilities,pipeline_spec_id)
        SELECT 'files','Files','ftp','{}',id FROM spec RETURNING id
    ), credential AS (
        INSERT INTO credentials (organization_id,slug,kind,credential_type,status,encrypted_payload)
        SELECT id,'fixture-ftp','static_secret','ftp','active','fixture'::bytea FROM org RETURNING id,organization_id
    ), source AS (
        INSERT INTO data_sources (organization_id,slug,name,type,config,is_active,credential_id)
        SELECT organization_id,'ftp','FTP','ftp','{"host":"ftp.example.test","base_path":"/"}',true,id FROM credential RETURNING id
    ) INSERT INTO data_source_bindings (organization_id,project_id,pipeline_spec_id,project_environment_id,data_source_ref_id,data_source_id)
    SELECT org.id,project.id,spec.id,pe.id,ref.id,source.id FROM org,project,spec,pe,ref,source`)
	require.NoError(t, err)
	qualify := []string{"qualify", "--organization", "fixture", "--project", "example", "--environment", "test", "--pipeline", "exports", "--binding", "files", "--directory", "reserved"}
	check("FTP artifact binding qualified", qualify...)
	check("artifact handoff enabled", "enable")
	var directory string
	require.NoError(t, pool.QueryRow(ctx, `SELECT directory FROM braidplane_admin.ftp_artifact_qualifications`).Scan(&directory))
	require.Equal(t, "reserved", directory)
	check("artifact handoff enabled", "status")
	check("artifact handoff disabled", "disable")
	check("artifact handoff disabled", "status")
}
