package postgres_test

import (
	"fmt"
	"testing"

	"github.com/Braidplane/braidplane-core/connector/sql/postgres/internal/pgoutput"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func TestRelationMatchesWire(t *testing.T) {
	if testing.Short() {
		t.Skip("requires isolated PostgreSQL fixture")
	}
	ctx := t.Context()
	cfg := getTestConfig()
	conn, err := pgx.Connect(ctx, fmt.Sprintf("host=localhost port=%d dbname=%s user=%s password=%s sslmode=disable connect_timeout=5", cfg.Port, cfg.Database, cfg.User, cfg.Password))
	require.NoError(t, err)
	defer func() { require.NoError(t, conn.Close(ctx)) }()
	exec := func(sql string) { _, err := conn.Exec(ctx, sql); require.NoError(t, err) }
	exec(`CREATE SCHEMA relation_test;
 CREATE TABLE relation_test.items(id bigint, removed text, price numeric(30,4), region varchar(8),
 PRIMARY KEY(region,id) INCLUDE(price));
 ALTER TABLE relation_test.items DROP COLUMN removed;
 ALTER TABLE relation_test.items REPLICA IDENTITY FULL;
 CREATE PUBLICATION relation_feed FOR TABLE relation_test.items`)
	defer exec("DROP PUBLICATION relation_feed; DROP SCHEMA relation_test CASCADE")
	slot := fmt.Sprintf("relation_%d", conn.PgConn().PID())
	_, err = conn.Exec(ctx, "SELECT pg_create_logical_replication_slot($1,'pgoutput',true)", slot)
	require.NoError(t, err)
	inspect := func() (pgoutput.Relation, error) {
		tx, err := conn.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly, IsoLevel: pgx.RepeatableRead})
		require.NoError(t, err)
		defer func() { require.NoError(t, tx.Rollback(ctx)) }()
		return pgoutput.InspectRelation(ctx, tx, "relation_feed", "relation_test", "items")
	}
	first, err := inspect()
	require.NoError(t, err)
	require.Equal(t, []string{"region", "id"}, first.Snapshot.Key)
	require.Equal(t, []int{2, 0}, first.Layout.Key)
	exec("INSERT INTO relation_test.items VALUES (7,1.2500,'north')")
	var wire []byte
	err = conn.QueryRow(ctx, `SELECT data FROM pg_logical_slot_peek_binary_changes($1,NULL,NULL,
 'proto_version','1','publication_names','relation_feed') WHERE get_byte(data,0)=82`, slot).Scan(&wire)
	require.NoError(t, err)
	require.Equal(t, wire, first.Message)
	require.NoError(t, first.Check(first))
	primary := pgoutput.Primary{SystemID: "1", Timeline: 1, Database: cfg.Database, DatabaseOID: 1, LoginOID: 2, Slot: slot}
	enrolled, err := first.Identity(primary)
	require.NoError(t, err)

	exec("ALTER TABLE relation_test.items DROP CONSTRAINT items_pkey, ADD PRIMARY KEY(id,region)")
	changed, err := inspect()
	require.NoError(t, err)
	require.Equal(t, first.Message, changed.Message)
	require.NotEqual(t, first.Layout.Key, changed.Layout.Key)
	reordered, err := changed.Identity(primary)
	require.NoError(t, err)
	require.NotEqual(t, enrolled, reordered)
	require.Error(t, changed.Check(first))
	exec("ALTER TABLE relation_test.items ALTER COLUMN price TYPE numeric(32,4)")
	altered, err := inspect()
	require.NoError(t, err)
	require.NotEqual(t, changed.Message, altered.Message)
	updated, err := altered.Identity(primary)
	require.NoError(t, err)
	require.NotEqual(t, reordered, updated)
	require.Error(t, altered.Check(changed))
	exec("ALTER TABLE relation_test.items ADD COLUMN custom jsonb")
	rejected, err := inspect()
	require.Error(t, err)
	require.Zero(t, rejected)
}
