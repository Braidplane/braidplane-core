package postgres_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// Exercise the version guard in docs-public/connectors/postgresql.md through
// the same input relation used by a pipeline sink.
func TestKeyedVersionReplay(t *testing.T) {
	if testing.Short() {
		t.Skip("requires isolated PostgreSQL fixture")
	}
	t.Parallel()
	ctx := transportsecurity.WithPlaintext(t.Context())
	cfg := getTestConfig()
	cfg.MaxConns = 1
	conn, err := postgres.New(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	_, err = executeSQL(ctx, conn, `CREATE TEMP TABLE customer_state (
 id text PRIMARY KEY, version bigint NOT NULL, state text CHECK (state IN ('active', 'deleted')), value text
 )`, nil)
	require.NoError(t, err)

	const applySQL = `INSERT INTO customer_state AS dest (id, version, state, value)
SELECT DISTINCT ON (id) id, version::bigint, state, value
FROM input
ORDER BY id, version::bigint DESC
ON CONFLICT (id) DO UPDATE
SET version = EXCLUDED.version, state = EXCLUDED.state, value = EXCLUDED.value
WHERE dest.version < EXCLUDED.version`
	change := func(id, version, state string, value any) map[string]any {
		return map[string]any{"id": id, "version": version, "state": state, "value": value}
	}
	write := func(rows ...map[string]any) (int, error) {
		t.Helper()
		result, err := executeSQL(ctx, conn, applySQL, map[string]any{
			sinkbinding.InternalInputRows:    rows,
			sinkbinding.InternalInputColumns: []string{"id", "version", "state", "value"},
		})
		if err != nil {
			return 0, err
		}
		return result.RowCount, nil
	}
	apply := func(want int, rows ...map[string]any) {
		t.Helper()
		count, err := write(rows...)
		require.NoError(t, err)
		require.Equal(t, want, count)
	}
	snapshot := func() []map[string]any {
		t.Helper()
		result, err := executeSQL(ctx, conn, `SELECT id,version::text,state,value,xmin::text AS written_by FROM customer_state ORDER BY id`, nil)
		require.NoError(t, err)
		return result.Rows
	}
	apply(2, change("a", "1", "active", "initial"), change("b", "1", "active", "retained"))
	batch := []map[string]any{change("a", "10", "active", "latest"), change("b", "3", "deleted", nil), change("a", "9", "active", "older")}
	apply(2, batch...)
	committed := snapshot()
	require.Len(t, committed, 2)
	require.Equal(t, "10", committed[0]["version"])
	require.Equal(t, "latest", committed[0]["value"])
	require.Equal(t, "3", committed[1]["version"])
	require.Equal(t, "deleted", committed[1]["state"])
	require.Nil(t, committed[1]["value"])

	// A lost checkpoint can replay the committed batch. Older rows must
	// neither rewrite the destination nor resurrect the deleted key.
	apply(0, batch...)
	apply(0, change("b", "2", "active", "stale"), change("a", "8", "active", "stale"))
	require.Equal(t, committed, snapshot())

	// Rejecting the second key rolls back the first key in this statement.
	_, err = write(change("a", "11", "active", "next"), change("b", "4", "invalid", "rejected"))
	require.ErrorIs(t, err, xerror.DestinationConstraintViolation())
	require.Equal(t, committed, snapshot())
	apply(1, change("a", "11", "active", "next"))
	require.Equal(t, "next", snapshot()[0]["value"])
}
