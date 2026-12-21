package e2e

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

func TestSelfHostedRuntimeGrantsDenySchemaAndLedgerChanges(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable Postgres")
	}
	pool := e2edb.OpenPostgresPool(t, "self-hosted runtime grants")
	suffix := fmt.Sprint(time.Now().UnixNano())
	runtimeRole, migratorRole := "runtime_"+suffix, "migrator_"+suffix
	runtimeID, migratorID := pgx.Identifier{runtimeRole}.Sanitize(), pgx.Identifier{migratorRole}.Sanitize()
	conn, err := pool.Acquire(t.Context())
	require.NoError(t, err)
	defer conn.Release()
	_, err = conn.Exec(t.Context(), "CREATE ROLE "+runtimeID+"; CREATE ROLE "+migratorID)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := pool.Exec(context.Background(), "DROP OWNED BY "+runtimeID+", "+migratorID+"; DROP ROLE "+runtimeID+", "+migratorID)
		require.NoError(t, err)
	})
	for _, capability := range []string{"public.pipeline_artifact_handoffs_active()", "public.qualified_ftp_artifact_storage(text,text,text,text,text)"} {
		var allowed bool
		require.NoError(t, conn.QueryRow(t.Context(), "SELECT has_function_privilege($1, $2, 'EXECUTE')", migratorRole, capability).Scan(&allowed))
		require.False(t, allowed, capability)
	}
	_, err = conn.Exec(t.Context(), "SELECT * FROM braidplane_admin.pipeline_artifact_activation, braidplane_admin.ftp_artifact_qualifications LIMIT 0")
	require.NoError(t, err, "both admin tables must exist")
	_, err = conn.Exec(t.Context(), `INSERT INTO braidplane_admin.ftp_artifact_qualifications
        VALUES (-1, -1, 'fixture', 'fixture', 'fixture/2026-02-30T00:00:00Z', 'fixture')`)
	var pgErr *pgconn.PgError
	require.ErrorAs(t, err, &pgErr)
	require.Equal(t, "23514", pgErr.Code, "a malformed credential revision must fail the qualification constraint")
	script, err := os.ReadFile("../../scripts/self-hosted-runtime-grants.sql")
	require.NoError(t, err)
	sql := strings.NewReplacer(`:'runtime_role'`, "'"+runtimeRole+"'", `:'migrator_role'`, "'"+migratorRole+"'", `:"runtime_role"`, runtimeID, `:"migrator_role"`, migratorID).Replace(string(script))
	_, err = conn.Exec(t.Context(), sql)
	require.NoError(t, err)
	_, err = conn.Exec(t.Context(), sql)
	require.NoError(t, err, "grant script must be repeatable")
	_, err = conn.Exec(t.Context(), "GRANT "+migratorID+" TO "+runtimeID)
	require.NoError(t, err)
	_, err = conn.Exec(t.Context(), sql)
	require.ErrorContains(t, err, "no inherited memberships")
	_, err = conn.Exec(t.Context(), "ROLLBACK; REVOKE "+migratorID+" FROM "+runtimeID)
	require.NoError(t, err)
	_, err = conn.Exec(t.Context(), "SET ROLE "+migratorID+"; CREATE TABLE public.fixture_runtime_grants (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, value text); RESET ROLE")
	require.NoError(t, err)
	_, err = conn.Exec(t.Context(), "SET ROLE "+runtimeID)
	require.NoError(t, err)
	defer func() { _, err := conn.Exec(context.Background(), "RESET ROLE"); require.NoError(t, err) }()
	_, err = conn.Exec(t.Context(), "INSERT INTO fixture_runtime_grants(value) VALUES ('synthetic'); UPDATE fixture_runtime_grants SET value='updated'; DELETE FROM fixture_runtime_grants")
	require.NoError(t, err)
	var active bool
	require.NoError(t, conn.QueryRow(t.Context(), "SELECT public.pipeline_artifact_handoffs_active()").Scan(&active))
	require.False(t, active, "runtime role must see the closed default gate")
	_, err = conn.Exec(t.Context(), "SELECT * FROM public.qualified_ftp_artifact_storage('fixture','fixture','fixture','fixture','fixture')")
	require.NoError(t, err, "runtime role must be able to look up qualified storage")
	version, err := postgres.LatestEmbeddedMigrationVersion()
	require.NoError(t, err)
	preflight, err := postgres.NewMigrationPreflight(conn, "core_schema_migrations", version)
	require.NoError(t, err)
	require.NoError(t, preflight.Check(t.Context()), "runtime role must support startup schema preflight")
	reserved := "runtime-slug-test-" + suffix
	_, err = conn.Exec(t.Context(), "INSERT INTO organizations(slug, name) VALUES ($1, 'Example')", reserved)
	require.NoError(t, err)
	_, err = conn.Exec(t.Context(), "DELETE FROM organizations WHERE slug=$1", reserved)
	require.NoError(t, err)
	_, err = conn.Exec(t.Context(), "INSERT INTO organizations(slug, name) VALUES ($1, 'Replacement')", reserved)
	require.True(t, postgres.IsUniqueViolation(err, "organizations_slug_key"), "%v", err)
	for _, denied := range []string{
		"CREATE TABLE public.fixture_forbidden(id int)",
		"ALTER TABLE public.fixture_runtime_grants ADD COLUMN forbidden text",
		"DELETE FROM public.core_schema_migrations",
		"SELECT * FROM braidplane_admin.resource_slug_reservations",
		"DELETE FROM braidplane_admin.resource_slug_reservations",
		"UPDATE braidplane_admin.pipeline_artifact_activation SET enabled = true",
		"DELETE FROM braidplane_admin.ftp_artifact_qualifications",
	} {
		_, err := conn.Exec(t.Context(), denied)
		require.ErrorAs(t, err, &pgErr, denied)
		require.Equal(t, "42501", pgErr.Code, denied)
	}
}
