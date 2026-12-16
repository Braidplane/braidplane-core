package pgoutput

import (
	"context"
	"strconv"
	"strings"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/jackc/pgx/v5"
)

var (
	errSlot   = xerror.New(xerror.KindInvalidInput, "PGOUTPUT_SLOT", "expected an inactive persistent pgoutput slot with retained WAL on the selected primary")
	errSource = xerror.New(xerror.KindInvalidInput, "PGOUTPUT_CONTINUITY", "cannot resume PostgreSQL capture from the saved source and position")
)

// Primary identifies one replication login and database on one primary timeline. Also bind
// checkpoints to the tenant, source, table, schema and publication.
type Primary struct {
	SystemID    string
	Timeline    uint32
	Database    string
	DatabaseOID uint32
	LoginOID    uint32
	Slot        string
}

// SlotState is a point-in-time check before START_REPLICATION. The caller
// must exclude competing consumers and operator changes through startup.
type SlotState struct {
	Primary   Primary
	Confirmed uint64
	Flushed   uint64
}

// Resume rejects a checkpoint that would skip data or acknowledge a
// position the primary has not flushed. A slot may rewind after restart.
func (s SlotState) Resume(saved Primary, end uint64) error {
	if saved != s.Primary || s.Confirmed == 0 || end < s.Confirmed || end > s.Flushed {
		return errSource
	}
	return nil
}

// InspectSlot runs on the dedicated replication=database connection before
// streaming. It never advances, creates or drops a slot.
func InspectSlot(ctx context.Context, conn *pgx.Conn, name string) (SlotState, error) {
	var s SlotState
	s.Primary.Slot = name
	var pos, confirmed, flushed string
	err := conn.QueryRow(ctx, "IDENTIFY_SYSTEM", pgx.QueryExecModeSimpleProtocol).Scan(&s.Primary.SystemID, &s.Primary.Timeline, &pos, &s.Primary.Database)
	if err != nil {
		return SlotState{}, errSlot.With(err)
	}
	err = conn.QueryRow(ctx, slotSQL, pgx.QueryExecModeSimpleProtocol, name).Scan(&s.Primary.DatabaseOID, &s.Primary.LoginOID, &confirmed, &flushed)
	if err != nil {
		return SlotState{}, errSlot.With(err)
	}
	s.Confirmed = parseLSN(confirmed)
	s.Flushed = parseLSN(flushed)
	if s.Confirmed == 0 || s.Flushed < s.Confirmed || s.Primary.Timeline == 0 || s.Primary.SystemID == "" || s.Primary.Database == "" || s.Primary.DatabaseOID == 0 || s.Primary.LoginOID == 0 {
		return SlotState{}, errSlot
	}
	return s, nil
}

func parseLSN(text string) uint64 {
	high, low, ok := strings.Cut(text, "/")
	if !ok || len(high) > 8 || len(low) > 8 {
		return 0
	}
	h, err := strconv.ParseUint(high, 16, 32)
	if err != nil {
		return 0
	}
	l, err := strconv.ParseUint(low, 16, 32)
	if err != nil {
		return 0
	}
	return h<<32 | l
}

const slotSQL = `
SELECT datoid, (SELECT oid FROM pg_catalog.pg_roles WHERE rolname = session_user),
       confirmed_flush_lsn::text, pg_catalog.pg_current_wal_flush_lsn()::text
FROM pg_catalog.pg_replication_slots
WHERE slot_name::text = $1 AND database = pg_catalog.current_database()
  AND NOT pg_catalog.pg_is_in_recovery()
  AND slot_type = 'logical' AND plugin = 'pgoutput'
  AND NOT (temporary OR active OR two_phase OR failover OR synced)
  AND restart_lsn IS NOT NULL AND confirmed_flush_lsn IS NOT NULL
  AND invalidation_reason IS NULL AND wal_status IN ('reserved','extended')`
