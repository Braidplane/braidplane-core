package e2e

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
)

func TestAdminSchemaExcludesRuntimeAndExecutor(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	pool := e2edb.OpenIsolatedPostgresPool(t, "admin schema grants")
	ctx := t.Context()
	conn, err := pool.Acquire(ctx)
	require.NoError(t, err)
	defer conn.Release()
	var owner string
	require.NoError(t, conn.QueryRow(ctx, `SELECT current_user`).Scan(&owner))
	suffix := fmt.Sprint(time.Now().UnixNano())
	runtime, executor := "runtime_"+suffix, "executor_"+suffix
	runtimeID, executorID := pgx.Identifier{runtime}.Sanitize(), pgx.Identifier{executor}.Sanitize()
	_, err = conn.Exec(ctx, "CREATE ROLE "+runtimeID+"; CREATE ROLE "+executorID)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := pool.Exec(context.Background(), "DROP OWNED BY "+runtimeID+", "+executorID+"; DROP ROLE "+runtimeID+", "+executorID)
		require.NoError(t, err)
	})
	var schemaOwner string
	require.NoError(t, conn.QueryRow(ctx, `SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname='braidplane_admin'`).Scan(&schemaOwner))
	require.Equal(t, owner, schemaOwner)
	for _, role := range []string{runtime, executor} {
		var access bool
		require.NoError(t, conn.QueryRow(ctx, `SELECT has_schema_privilege($1,'braidplane_admin','USAGE,CREATE')`, role).Scan(&access))
		require.False(t, access)
	}
	_, err = conn.Exec(ctx, "GRANT USAGE, CREATE ON SCHEMA braidplane_admin TO "+runtimeID+", "+executorID)
	require.NoError(t, err)
	replace := strings.NewReplacer(`:'runtime_role'`, "'"+runtime+"'", `:"runtime_role"`, runtimeID,
		`:'executor_role'`, "'"+executor+"'", `:"executor_role"`, executorID,
		`:'migrator_role'`, "'"+strings.ReplaceAll(owner, "'", "''")+"'", `:"migrator_role"`, pgx.Identifier{owner}.Sanitize())
	for _, script := range []string{"../../scripts/self-hosted-runtime-grants.sql", "../../scripts/installation/execution-grants.sql"} {
		raw, err := os.ReadFile(script)
		require.NoError(t, err)
		_, err = conn.Exec(ctx, replace.Replace(string(raw)))
		require.NoError(t, err)
	}
	for _, role := range []string{runtime, executor} {
		var access bool
		require.NoError(t, conn.QueryRow(ctx, `SELECT has_schema_privilege($1,'braidplane_admin','USAGE,CREATE')`, role).Scan(&access))
		require.False(t, access, "grant reapplication must clear direct schema access")
	}

	_, err = conn.Exec(ctx, `CREATE TABLE braidplane_admin.fixture_setting (value boolean); INSERT INTO braidplane_admin.fixture_setting VALUES (false)`)
	require.NoError(t, err)
	for _, role := range []string{runtimeID, executorID} {
		_, err := conn.Exec(ctx, "SET ROLE "+role)
		require.NoError(t, err)
		_, denied := conn.Exec(ctx, `UPDATE braidplane_admin.fixture_setting SET value = true`)
		_, err = conn.Exec(ctx, "RESET ROLE")
		require.NoError(t, err)
		var permission *pgconn.PgError
		require.ErrorAs(t, denied, &permission)
		require.Equal(t, "42501", permission.Code)
	}
}
