package postgres_test

import (
	"fmt"
	"testing"

	"github.com/Braidplane/braidplane-core/connector/sql/postgres/internal/pgoutput"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func TestPublicationEligibility(t *testing.T) {
	if testing.Short() {
		t.Skip("requires isolated PostgreSQL fixture")
	}
	ctx := t.Context()
	cfg := getTestConfig()
	conn, err := pgx.Connect(ctx, fmt.Sprintf("host=localhost port=%d dbname=%s user=%s password=%s sslmode=disable connect_timeout=5", cfg.Port, cfg.Database, cfg.User, cfg.Password))
	require.NoError(t, err)
	defer func() { require.NoError(t, conn.Close(ctx)) }()
	tx, err := conn.Begin(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, tx.Rollback(ctx)) }()
	_, err = tx.Exec(ctx, `
 CREATE SCHEMA capture_test;
 CREATE TABLE capture_test.items(id integer PRIMARY KEY, price integer);
 CREATE TABLE capture_test.extra(id integer PRIMARY KEY);
 ALTER TABLE capture_test.items REPLICA IDENTITY FULL;
 CREATE PUBLICATION capture_test_feed FOR TABLE ONLY capture_test.items`)
	require.NoError(t, err)
	inspect := func(tx pgx.Tx) (pgoutput.Publication, error) {
		return pgoutput.InspectPublication(ctx, tx, "capture_test_feed", "capture_test", "items")
	}
	initial, err := inspect(tx)
	require.NoError(t, err)
	require.NotZero(t, initial.TableOID)
	require.NotZero(t, initial.PublicationOID)
	for _, tc := range []struct{ name, ddl string }{
		{"no deletes", "ALTER PUBLICATION capture_test_feed SET (publish='insert, update, truncate')"},
		{"no truncates", "ALTER PUBLICATION capture_test_feed SET (publish='insert, update, delete')"},
		{"another table", "ALTER PUBLICATION capture_test_feed ADD TABLE capture_test.extra"},
		{"row filter", "ALTER PUBLICATION capture_test_feed SET TABLE capture_test.items WHERE (id > 0)"},
		{"columns", "ALTER PUBLICATION capture_test_feed SET TABLE capture_test.items (id)"},
		{"default identity", "ALTER TABLE capture_test.items REPLICA IDENTITY DEFAULT"},
		{"no key", "ALTER TABLE capture_test.items DROP CONSTRAINT items_pkey"},
		{"row security", "ALTER TABLE capture_test.items ENABLE ROW LEVEL SECURITY"},
		{"generated column", "ALTER TABLE capture_test.items ADD COLUMN tax int GENERATED ALWAYS AS (price / 5) STORED"},
		{"missing publication", "DROP PUBLICATION capture_test_feed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sub, err := tx.Begin(ctx)
			require.NoError(t, err)
			defer func() { require.NoError(t, sub.Rollback(ctx)) }()
			_, err = sub.Exec(ctx, tc.ddl)
			require.NoError(t, err)
			got, err := inspect(sub)
			require.Error(t, err)
			require.Zero(t, got)
		})
	}
	_, err = tx.Exec(ctx, "DROP PUBLICATION capture_test_feed; CREATE PUBLICATION capture_test_feed FOR TABLE capture_test.items")
	require.NoError(t, err)
	changed, err := inspect(tx)
	require.NoError(t, err)
	require.NotEqual(t, initial.PublicationOID, changed.PublicationOID)
	require.Equal(t, initial.TableOID, changed.TableOID)
}
