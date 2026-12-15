package postgres_test

import (
	"fmt"
	"testing"

	"github.com/Braidplane/braidplane-core/connector/sql/postgres/internal/pgoutput"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func TestSlotContinuity(t *testing.T) {
	if testing.Short() {
		t.Skip("requires isolated PostgreSQL fixture")
	}
	ctx := t.Context()
	cfg := getTestConfig()
	conf, err := pgx.ParseConfig(fmt.Sprintf("host=localhost port=%d dbname=%s user=%s password=%s sslmode=disable connect_timeout=5 replication=database", cfg.Port, cfg.Database, cfg.User, cfg.Password))
	require.NoError(t, err)
	conf.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	c, err := pgx.ConnectConfig(ctx, conf)
	require.NoError(t, err)
	defer func() { require.NoError(t, c.Close(ctx)) }()
	name := fmt.Sprintf("capture_%d", c.PgConn().PID())
	_, err = pgoutput.InspectSlot(ctx, c, name)
	require.Error(t, err)
	_, err = c.Exec(ctx, "SELECT pg_create_logical_replication_slot($1,'pgoutput')", name)
	require.NoError(t, err)
	defer func() {
		_, err := c.Exec(ctx, "SELECT pg_drop_replication_slot($1)", name)
		require.NoError(t, err)
	}()
	first, err := pgoutput.InspectSlot(ctx, c, name)
	require.NoError(t, err)
	require.Equal(t, cfg.Database, first.Primary.Database)
	require.NoError(t, first.Resume(first.Primary, first.Confirmed))
	require.Error(t, first.Resume(first.Primary, first.Confirmed-1))
	require.Error(t, first.Resume(first.Primary, first.Flushed+1))
	other := first.Primary
	other.Timeline++
	require.Error(t, first.Resume(other, first.Confirmed))
	_, err = c.Exec(ctx, "SELECT pg_logical_emit_message(false,'probe','synthetic',true)")
	require.NoError(t, err)
	_, err = c.Exec(ctx, "SELECT pg_replication_slot_advance($1,pg_current_wal_flush_lsn())", name)
	require.NoError(t, err)
	advanced, err := pgoutput.InspectSlot(ctx, c, name)
	require.NoError(t, err)
	require.Greater(t, advanced.Confirmed, first.Confirmed)
	require.Error(t, advanced.Resume(first.Primary, first.Confirmed))
	rewound := advanced
	rewound.Confirmed = first.Confirmed
	require.NoError(t, rewound.Resume(first.Primary, advanced.Confirmed))
	_, err = c.Exec(ctx, "SELECT pg_create_logical_replication_slot($1,'pgoutput',true)", name+"_temp")
	require.NoError(t, err)
	_, err = pgoutput.InspectSlot(ctx, c, name+"_temp")
	require.Error(t, err)
}
