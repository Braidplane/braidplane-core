package postgres_test

import (
	"context"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/connector/sql/postgres/internal/pgoutput"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
)

// Apply the real snapshot and both copies of the first transaction through
// the SQL sink's input relation. The temporary table belongs to this test.
func checkDestination(t *testing.T, ctx context.Context, start uint64, snapshot [][][]byte, first, replay pgoutput.Commit) {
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
SELECT DISTINCT ON (id::int) id::int,price::int,deleted::boolean,end_lsn::numeric,ordinal::int
FROM input
ORDER BY id::int,end_lsn::numeric DESC,ordinal::int DESC
ON CONFLICT(id) DO UPDATE SET price=excluded.price, deleted=excluded.deleted,
end_lsn=excluded.end_lsn, ordinal=excluded.ordinal
WHERE (dest.end_lsn,dest.ordinal)<(excluded.end_lsn,excluded.ordinal)`
	apply := func(rows []map[string]any, want int) {
		t.Helper()
		written, err := executeSQL(sinkbinding.WithSinkExecution(ctx), conn, upsert, map[string]any{
			sinkbinding.InternalInputRows:    rows,
			sinkbinding.InternalInputColumns: []string{"id", "price", "deleted", "end_lsn", "ordinal"},
		})
		require.NoError(t, err)
		require.Equal(t, want, written.RowCount)
	}
	baseline := make([]map[string]any, 0, len(snapshot))
	for _, row := range snapshot {
		baseline = append(baseline, map[string]any{"id": string(row[0]), "price": string(row[1]), "deleted": "false", "end_lsn": strconv.FormatUint(start, 10), "ordinal": "0"})
	}
	changes := func(tx pgoutput.Commit) []map[string]any {
		rows := make([]map[string]any, 0, len(tx.Changes))
		for i, c := range tx.Changes {
			row := map[string]any{"end_lsn": strconv.FormatUint(tx.End, 10), "ordinal": strconv.Itoa(i), "deleted": strconv.FormatBool(c.After == nil)}
			if c.After == nil {
				row["id"], row["price"] = *c.Before[0], nil
			} else {
				row["id"], row["price"] = *c.After[0], *c.After[1]
			}
			rows = append(rows, row)
		}
		return rows
	}
	apply(baseline, len(snapshot))
	apply(changes(first), 2)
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
