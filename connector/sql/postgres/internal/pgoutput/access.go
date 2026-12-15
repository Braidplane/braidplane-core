package pgoutput

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/jackc/pgx/v5"
)

// CheckCaptureAccess checks the connected account before exporting a snapshot
// or starting replication. It cannot limit replication to the selected table.
// The operator must approve the account and control grants throughout capture.
func CheckCaptureAccess(ctx context.Context, conn *pgx.Conn, schema, table string) error {
	var allowed bool
	err := conn.QueryRow(ctx, accessSQL, pgx.QueryExecModeSimpleProtocol, schema, table).Scan(&allowed)
	if err != nil {
		return xerror.New(xerror.KindInternal, "PGOUTPUT_ACCESS_CHECK", "could not check PostgreSQL capture grants").With(err)
	}
	if !allowed {
		return xerror.New(xerror.KindInvalidInput, "PGOUTPUT_ACCESS", "use a non-superuser replication login with database connect, schema usage and table select privileges")
	}
	return nil
}

const accessSQL = `
SELECT EXISTS (
  SELECT 1
  FROM pg_catalog.pg_roles r
  CROSS JOIN pg_catalog.pg_class t
  JOIN pg_catalog.pg_namespace n ON n.oid = t.relnamespace
  WHERE r.rolname = session_user AND current_user = session_user
    AND r.rolcanlogin AND r.rolreplication AND NOT r.rolsuper
    AND n.nspname::text = $1 AND t.relname::text = $2
    AND pg_catalog.has_database_privilege(pg_catalog.current_database(), 'CONNECT')
    AND pg_catalog.has_schema_privilege(n.oid, 'USAGE')
    AND pg_catalog.has_table_privilege(t.oid, 'SELECT')
)`
