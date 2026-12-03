package client

import (
	"context"
	"database/sql"

	"github.com/Braidplane/braidplane-core/pkg/snowflakewif"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

type savedReadKey struct{}

// SavedRead holds the resolved table and bound SQL for one admitted Snowflake statement.
type SavedRead struct {
	Account, Database, Schema, Table string
	Original, Referencing            string
}

// WithSavedRead confines the provider client to the adapter's admitted statement.
func WithSavedRead(ctx context.Context, read SavedRead) context.Context {
	return context.WithValue(ctx, savedReadKey{}, &read)
}

// Use a typed session reference so a view or external table cannot supply the reference.
const savedTableReferenceSQL = `SELECT SYSTEM$REFERENCE('TABLE', ?, 'SESSION', 'SELECT')
FROM IDENTIFIER(?)
WHERE TABLE_CATALOG = ? AND TABLE_SCHEMA = ? AND TABLE_NAME = ?
  AND TABLE_TYPE = 'BASE TABLE' AND IS_TEMPORARY = 'NO' AND IS_ICEBERG = 'NO'
  AND IS_DYNAMIC = 'NO' AND IS_HYBRID = 'NO'
LIMIT 2`

func (r SavedRead) reference(ctx context.Context, conn *sql.Conn) (string, error) {
	database := snowflakewif.QuoteIdentifier(r.Database)
	table := database + "." + snowflakewif.QuoteIdentifier(r.Schema) + "." + snowflakewif.QuoteIdentifier(r.Table)
	rows, err := conn.QueryContext(ctx, savedTableReferenceSQL, table, database+".INFORMATION_SCHEMA.TABLES", r.Database, r.Schema, r.Table)
	if err != nil {
		return "", xerror.Wrapf("resolve Snowflake table reference: %w", err)
	}
	defer func() { _ = rows.Close() }()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return "", xerror.Wrapf("read Snowflake table reference: %w", err)
		}
		return "", xerror.SourceSchemaReferenceInvalid().Detail("Snowflake saved query needs an ordinary table visible to the saved role")
	}
	var reference string
	if err := rows.Scan(&reference); err != nil || reference == "" || rows.Next() {
		return "", xerror.SourceSchemaReferenceInvalid().Detail("Snowflake did not return one table reference")
	}
	if err := rows.Err(); err != nil {
		return "", xerror.Wrapf("complete Snowflake table reference: %w", err)
	}
	return reference, nil
}
