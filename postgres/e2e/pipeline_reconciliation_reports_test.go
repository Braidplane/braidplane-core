package e2e

import (
	"crypto/sha256"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/postgres/mcpauth"
	"github.com/Braidplane/braidplane-core/postgres/reconciliationreports"
	"github.com/Braidplane/braidplane-core/postgres/retention"
)

func TestRetainedPipelineReconciliationReports(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	ctx := t.Context()
	pool := e2edb.OpenIsolatedPostgresPool(t, "pipeline reconciliation reports")
	exec := func(statement string, args ...any) {
		t.Helper()
		_, err := pool.Exec(ctx, statement, args...)
		require.NoError(t, err)
	}
	exec(`
INSERT INTO organizations (id, name, slug) VALUES (10,'Alpha','alpha'), (20,'Beta','beta');
INSERT INTO projects (id, organization_id, name, slug) VALUES
    (11,10,'Pipelines','pipelines'), (12,10,'Separate','separate'), (21,20,'Pipelines','pipelines');
INSERT INTO roles (id, organization_id, name, slug) VALUES (13,10,'Author','author');
INSERT INTO users (id, slug, email, role, verified_at) VALUES (16,'author','author@example.test','user',now());
INSERT INTO organization_members (organization_id, user_id, role_id) VALUES (10,16,13);
INSERT INTO api_keys (id, organization_id, name, slug, token_hash, token_prefix, role_id)
    VALUES (14,10,'Fixture machine','machine','fixture-key','fixture',13);
INSERT INTO mcp_oauth_machine_clients (issuer, audience, client_id, client_secret_hash, api_key_id, api_key_token_hash, expires_at)
    VALUES ('https://issuer.example.test','https://core.example.test/api/mcp','machine',repeat('0',64),14,'fixture-key',now()+interval '1 day');`)
	issuance := mcpauth.Issuance{Issuer: "https://issuer.example.test", Audience: "https://core.example.test/api/mcp", ClientID: "reader"}
	firstGrant, err := mcpauth.CreateUserGrant(ctx, pool, issuance, "author", mcpauth.UserGrantScope{Organization: "alpha"}, 1, 120, []string{})
	require.NoError(t, err)
	secondGrant, err := mcpauth.CreateUserGrant(ctx, pool, issuance, "author", mcpauth.UserGrantScope{Organization: "alpha"}, 1, 7200, []string{})
	require.NoError(t, err)
	var machineGrant int64
	err = pool.QueryRow(ctx, `INSERT INTO mcp_oauth_grants (issuer, audience, client_id, machine_client_id, expires_at)
VALUES ($1, $2, 'machine', 'machine', now()+interval '1 day') RETURNING grant_id`, issuance.Issuer, issuance.Audience).Scan(&machineGrant)
	require.NoError(t, err)

	repo := reconciliationreports.Repository{}
	scope := reconciliationreports.Scope{Organization: "alpha", Project: "pipelines", GrantID: firstGrant, ReportID: uuid.New()}
	report := reconciliationreports.Report{
		EncryptedAccess: []byte("synthetic access metadata"), EncryptedChunks: [][]byte{[]byte("first"), []byte("second")},
		SizeBytes: 11, SHA256: sha256.Sum256([]byte("firstsecond")),
	}
	expires, err := repo.Create(ctx, pool, scope, report)
	require.NoError(t, err)
	var grantExpiry time.Time
	require.NoError(t, pool.QueryRow(ctx, `SELECT expires_at FROM mcp_oauth_grants WHERE grant_id=$1`, firstGrant).Scan(&grantExpiry))
	require.True(t, expires.Equal(grantExpiry), "report must expire by the end of the grant")
	for i, ciphertext := range report.EncryptedChunks {
		chunk, err := repo.ReadChunk(ctx, pool, scope, int32(i))
		require.NoError(t, err)
		require.Equal(t, ciphertext, chunk.Ciphertext)
		require.Equal(t, report.EncryptedAccess, chunk.EncryptedAccess)
		require.Equal(t, report.SizeBytes, chunk.SizeBytes)
		require.Equal(t, report.SHA256, chunk.SHA256)
		require.True(t, expires.Equal(chunk.ExpiresAt))
	}
	_, err = repo.ReadChunk(ctx, pool, scope, 2)
	require.ErrorIs(t, err, reconciliationreports.ErrUnavailable)

	otherGrant, otherProject, otherTenant := scope, scope, scope
	otherGrant.GrantID = secondGrant
	otherProject.Project = "separate"
	otherTenant.Organization = "beta"
	for _, other := range []reconciliationreports.Scope{otherGrant, otherProject, otherTenant} {
		_, err := repo.ReadChunk(ctx, pool, other, 0)
		require.ErrorIs(t, err, reconciliationreports.ErrUnavailable)
	}
	otherTenant.ReportID = uuid.New()
	_, err = repo.Create(ctx, pool, otherTenant, report)
	require.ErrorIs(t, err, reconciliationreports.ErrUnavailable)

	broken := scope
	broken.ReportID = uuid.New()
	bad := report
	bad.EncryptedChunks = [][]byte{[]byte("valid"), nil}
	_, err = repo.Create(ctx, pool, broken, bad)
	require.Error(t, err)
	var stored bool
	require.NoError(t, pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pipeline_reconciliation_reports WHERE id=$1)`, broken.ReportID.String()).Scan(&stored))
	require.False(t, stored, "invalid chunks must roll back the report")

	machine := scope
	machine.GrantID, machine.ReportID = machineGrant, uuid.New()
	_, err = repo.Create(ctx, pool, machine, report)
	require.NoError(t, err)
	_, err = repo.ReadChunk(ctx, pool, machine, 0)
	require.NoError(t, err)
	exec(`UPDATE mcp_oauth_machine_clients SET revoked_at=now() WHERE client_id='machine'`)
	_, err = repo.ReadChunk(ctx, pool, machine, 0)
	require.ErrorIs(t, err, reconciliationreports.ErrUnavailable)
	require.NoError(t, mcpauth.RevokeGrant(ctx, pool, scope.GrantID))
	_, err = repo.ReadChunk(ctx, pool, scope, 0)
	require.ErrorIs(t, err, reconciliationreports.ErrUnavailable)

	otherGrant.ReportID = uuid.New()
	_, err = repo.Create(ctx, pool, otherGrant, report)
	require.NoError(t, err)
	exec(`UPDATE pipeline_reconciliation_reports SET expires_at=now()-interval '1 second' WHERE id=$1`, otherGrant.ReportID.String())
	_, err = repo.ReadChunk(ctx, pool, otherGrant, 0)
	require.ErrorIs(t, err, reconciliationreports.ErrUnavailable)
	deleted, err := retention.New().DeleteExpiredMCPOAuthTransientRecords(ctx, pool)
	require.NoError(t, err)
	require.Zero(t, deleted, "report cleanup leaves the OAuth row count unchanged")
	require.NoError(t, pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pipeline_reconciliation_report_chunks WHERE report_id=$1)`, otherGrant.ReportID.String()).Scan(&stored))
	require.False(t, stored, "retention must remove the report and its chunks")
}
