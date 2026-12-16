package postgres_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/connector/sql/postgres/internal/pgoutput"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// Apply the real snapshot and both copies of the first transaction through
// the SQL sink's input relation. The temporary table belongs to this test.
func checkDestination(t *testing.T, ctx context.Context, table pgoutput.Relation, start uint64, snapshot [][][]byte, first, replay pgoutput.Commit) {
	t.Helper()
	ctx = transportsecurity.WithPlaintext(ctx)
	cfg := getTestConfig()
	cfg.MaxConns = 1
	conn, err := postgres.New(ctx, cfg)
	require.NoError(t, err)
	defer func() { require.NoError(t, conn.Close()) }()
	_, err = executeSQL(ctx, conn, `CREATE TEMP TABLE item_state (
 id int PRIMARY KEY, price int, deleted boolean NOT NULL,
 end_lsn numeric(20,0) NOT NULL, ordinal int NOT NULL
 )`, nil)
	require.NoError(t, err)

	// A single transaction can change a key more than once. Keep its
	// last change and retain the version even when the row was deleted.
	const upsert = `INSERT INTO item_state AS dest (id,price,deleted,end_lsn,ordinal)
SELECT DISTINCT ON ((row_key::jsonb->>'id')::int)
 (row_key::jsonb->>'id')::int,(after_row::jsonb->>'price')::int,operation='delete',end_lsn::numeric,ordinal::int
FROM input
ORDER BY (row_key::jsonb->>'id')::int,end_lsn::numeric DESC,ordinal::int DESC
ON CONFLICT(id) DO UPDATE SET price=excluded.price, deleted=excluded.deleted,
end_lsn=excluded.end_lsn, ordinal=excluded.ordinal
WHERE (dest.end_lsn,dest.ordinal)<(excluded.end_lsn,excluded.ordinal)`
	write := func(batch result.SQLResult) (*result.SQLResult, error) {
		return executeSQL(sinkbinding.WithSinkExecution(ctx), conn, upsert, map[string]any{
			sinkbinding.InternalInputRows:    batch.Rows,
			sinkbinding.InternalInputColumns: batch.ColumnNames,
		})
	}
	apply := func(batch result.SQLResult, want int) {
		t.Helper()
		written, err := write(batch)
		require.NoError(t, err)
		require.Equal(t, want, written.RowCount)
	}
	baseline, err := table.SnapshotResult(ctx, start, snapshot, types.ExecutionLimits{})
	require.NoError(t, err)
	changes := func(tx pgoutput.Commit) result.SQLResult {
		t.Helper()
		out, err := table.ChangeResult(ctx, []pgoutput.Commit{tx}, types.ExecutionLimits{})
		require.NoError(t, err)
		return out
	}
	apply(baseline, len(snapshot))
	// Reject the second key after the upsert has processed the deletion
	// of key 1. Both keys must retain their pre-statement state.
	_, err = executeSQL(ctx, conn, `ALTER TABLE item_state ADD CONSTRAINT refuse_price CHECK (id<>1101 OR price<>2)`, nil)
	require.NoError(t, err)
	batch := changes(first)
	_, err = write(batch)
	require.ErrorIs(t, err, xerror.DestinationConstraintViolation())
	unchanged, err := executeSQL(ctx, conn, `SELECT id::text, price::text, deleted::text, end_lsn::text
 FROM item_state WHERE id IN (1,1101)`, nil)
	require.NoError(t, err)
	require.Len(t, unchanged.Rows, 1)
	require.Equal(t, "1", unchanged.Rows[0]["id"])
	require.Equal(t, "1", unchanged.Rows[0]["price"])
	require.Equal(t, "false", unchanged.Rows[0]["deleted"])
	require.Equal(t, baseline.Rows[0]["end_lsn"], unchanged.Rows[0]["end_lsn"])
	_, err = executeSQL(ctx, conn, "ALTER TABLE item_state DROP CONSTRAINT refuse_price", nil)
	require.NoError(t, err)
	apply(batch, 2)
	apply(changes(replay), 0)
	apply(baseline, 0)

	state, err := executeSQL(ctx, conn, `SELECT id::text, price::text, deleted::text, ordinal::text
 FROM item_state WHERE id IN (1,1101) ORDER BY item_state.id`, nil)
	require.NoError(t, err)
	require.Len(t, state.Rows, 2)
	require.Equal(t, "1", state.Rows[0]["id"])
	require.Equal(t, "true", state.Rows[0]["deleted"])
	require.Nil(t, state.Rows[0]["price"])
	require.Equal(t, "1101", state.Rows[1]["id"])
	require.Equal(t, "2", state.Rows[1]["price"])
	require.Equal(t, "1", state.Rows[1]["ordinal"])
}
