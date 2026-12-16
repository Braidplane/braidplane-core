package pgoutput

import (
	"context"

	"github.com/jackc/pgx/v5"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
)

// Setup is only for explicit enrollment. A failed attempt can leave a
// persistent slot retaining WAL. Inspect it before retrying. Never drop
// or reuse a slot automatically.
type Setup struct {
	Slot, Publication, Schema, Table string
	MaxResultRows                    int
}

// Baseline is a complete but still volatile snapshot. Save Data and End
// together only after delivery. No streaming feedback is sent here.
type Baseline struct {
	Source   SourceIdentity
	Relation Relation
	Rows     [][][]byte
	Data     []byte
	End      uint64
}

// Create uses two dedicated sessions on the approved primary. The caller
// controls DDL and slot access until enrollment is durable. Approval must
// cover the exact login, database, table, publication and new slot.
func (s Setup) Create(ctx context.Context, exporter, reader *pgx.Conn, approve func(context.Context, SourceIdentity) error) (Baseline, error) {
	ctx, cancel := context.WithTimeout(ctx, maxDuration)
	defer cancel()
	for _, c := range []*pgx.Conn{exporter, reader} {
		if c != nil {
			defer func() { _ = c.Close(ctx) }()
		}
	}
	if exporter == reader || !slotName.MatchString(s.Slot) || !publicationName.MatchString(s.Publication) ||
		approve == nil || !providercall.HasCheck(ctx) {
		return Baseline{}, errSnapshot
	}
	var primary Primary
	for _, conn := range []*pgx.Conn{exporter, reader} {
		if !setupSession(conn) || conn.Config().User != exporter.Config().User {
			return Baseline{}, errSnapshot
		}
		if err := providercall.CheckDispatch(ctx); err != nil {
			return Baseline{}, err
		}
		if conn == exporter {
			if err := LockReader(ctx, conn, s.Slot); err != nil {
				return Baseline{}, err
			}
		}
		observed, err := s.primary(ctx, conn)
		if err != nil {
			return Baseline{}, err
		}
		if conn == reader && primary != observed {
			return Baseline{}, errSource
		}
		primary = observed
	}
	relation, err := s.relation(ctx, exporter)
	if err != nil {
		return Baseline{}, err
	}
	source, err := relation.Identity(primary)
	if err != nil {
		return Baseline{}, err
	}
	if err := providercall.Check(ctx); err != nil {
		return Baseline{}, err
	}
	if err := approve(ctx, source); err != nil {
		return Baseline{}, err
	}
	if err := providercall.CheckDispatch(ctx); err != nil {
		return Baseline{}, err
	}
	if err := CheckCaptureAccess(ctx, exporter, s.Schema, s.Table); err != nil {
		return Baseline{}, err
	}
	if err := providercall.CheckDispatch(ctx); err != nil {
		return Baseline{}, err
	}
	var name, point, snapshot, plugin string
	// The replication command cannot bind parameters. Slot names passed
	// the restricted alphabet check above, including digit-leading names.
	err = exporter.QueryRow(ctx, `CREATE_REPLICATION_SLOT "`+s.Slot+`" LOGICAL pgoutput (SNAPSHOT 'export')`, pgx.QueryExecModeSimpleProtocol).Scan(&name, &point, &snapshot, &plugin)
	if err != nil {
		return Baseline{}, errSnapshot.With(err)
	}
	end := parseLSN(point)
	if name != s.Slot || plugin != "pgoutput" || snapshot == "" || end == 0 {
		return Baseline{}, errSnapshot
	}
	// Any further command on exporter invalidates the exported snapshot.
	if err := providercall.CheckDispatch(ctx); err != nil {
		return Baseline{}, err
	}
	tx, err := reader.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return Baseline{}, errSnapshot.With(err)
	}
	quoted, err := reader.PgConn().EscapeString(snapshot)
	if err != nil {
		return Baseline{}, errSnapshot.With(err)
	}
	if err := providercall.CheckDispatch(ctx); err != nil {
		return Baseline{}, err
	}
	if _, err := tx.Exec(ctx, "SET TRANSACTION SNAPSHOT '"+quoted+"'"); err != nil {
		return Baseline{}, errSnapshot.With(err)
	}
	poll := Poll{Relation: relation}
	current, err := poll.checkTable(ctx, tx)
	if err != nil {
		return Baseline{}, err
	}
	rows, err := current.Snapshot.Copy(ctx, tx, s.MaxResultRows)
	if err != nil {
		return Baseline{}, err
	}
	// Keep the table lock while checking fresh publication and slot state.
	if _, err := poll.inspect(ctx, exporter); err != nil {
		return Baseline{}, err
	}
	if err := providercall.CheckDispatch(ctx); err != nil {
		return Baseline{}, err
	}
	if err := CheckCaptureAccess(ctx, exporter, s.Schema, s.Table); err != nil {
		return Baseline{}, err
	}
	if err := providercall.CheckDispatch(ctx); err != nil {
		return Baseline{}, err
	}
	state, err := InspectSlot(ctx, exporter, s.Slot)
	if err != nil {
		return Baseline{}, err
	}
	if state.Primary != primary || state.Confirmed != end {
		return Baseline{}, errSource
	}
	if err := tx.Rollback(ctx); err != nil {
		return Baseline{}, errSnapshot.With(err)
	}
	data, err := current.EncodeSnapshot(primary, end, rows)
	if err != nil {
		return Baseline{}, err
	}
	if err := providercall.Check(ctx); err != nil {
		return Baseline{}, err
	}
	if err := ctx.Err(); err != nil {
		return Baseline{}, err
	}
	return Baseline{Source: source, Relation: current, End: end, Rows: rows, Data: data}, nil
}

func (s Setup) primary(ctx context.Context, c *pgx.Conn) (Primary, error) {
	if err := providercall.CheckDispatch(ctx); err != nil {
		return Primary{}, err
	}
	if err := CheckCaptureAccess(ctx, c, s.Schema, s.Table); err != nil {
		return Primary{}, err
	}
	p := Primary{Slot: s.Slot}
	var pos string
	if err := providercall.CheckDispatch(ctx); err != nil {
		return Primary{}, err
	}
	err := c.QueryRow(ctx, "IDENTIFY_SYSTEM", pgx.QueryExecModeSimpleProtocol).Scan(&p.SystemID, &p.Timeline, &pos, &p.Database)
	if err != nil {
		return Primary{}, errSnapshot.With(err)
	}
	if err := providercall.CheckDispatch(ctx); err != nil {
		return Primary{}, err
	}
	err = c.QueryRow(ctx, `
SELECT d.oid, r.oid
FROM pg_catalog.pg_database d CROSS JOIN pg_catalog.pg_roles r
WHERE d.datname = pg_catalog.current_database() AND r.rolname = session_user
  AND NOT pg_catalog.pg_is_in_recovery()`, pgx.QueryExecModeSimpleProtocol).Scan(&p.DatabaseOID, &p.LoginOID)
	if err != nil {
		return Primary{}, errSnapshot.With(err)
	}
	return p, nil
}

func setupSession(conn *pgx.Conn) bool {
	if conn == nil || conn.IsClosed() || conn.PgConn().TxStatus() != 'I' {
		return false
	}
	cfg := conn.Config()
	return cfg.RuntimeParams["replication"] == "database" && cfg.MaxProtocolMessageBodyLen > 0 && cfg.MaxProtocolMessageBodyLen <= snapshotLimit
}

func (s Setup) relation(ctx context.Context, conn *pgx.Conn) (Relation, error) {
	if err := providercall.CheckDispatch(ctx); err != nil {
		return Relation{}, err
	}
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return Relation{}, errSnapshot.With(err)
	}
	if err := providercall.CheckDispatch(ctx); err != nil {
		_ = tx.Rollback(ctx)
		return Relation{}, err
	}
	relation, err := InspectRelation(ctx, tx, s.Publication, s.Schema, s.Table)
	closeErr := tx.Rollback(ctx)
	if err != nil {
		return Relation{}, err
	}
	if closeErr != nil {
		return Relation{}, errSnapshot.With(closeErr)
	}
	return relation, nil
}

// Preview checks a proposed source without reserving the name or creating a
// slot. Create must inspect the source again under the reader lock.
func (s Setup) Preview(ctx context.Context, conn *pgx.Conn) (SourceIdentity, error) {
	if !setupSession(conn) || !slotName.MatchString(s.Slot) || !publicationName.MatchString(s.Publication) || !providercall.HasCheck(ctx) {
		return SourceIdentity{}, errSnapshot
	}
	primary, err := s.primary(ctx, conn)
	if err != nil {
		return SourceIdentity{}, err
	}
	if err := providercall.CheckDispatch(ctx); err != nil {
		return SourceIdentity{}, err
	}
	var exists bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_replication_slots WHERE slot_name=$1)`, pgx.QueryExecModeSimpleProtocol, s.Slot).Scan(&exists); err != nil {
		return SourceIdentity{}, errSnapshot.With(err)
	}
	if exists {
		return SourceIdentity{}, errSnapshot
	}
	relation, err := s.relation(ctx, conn)
	if err != nil {
		return SourceIdentity{}, err
	}
	if err := providercall.Check(ctx); err != nil {
		return SourceIdentity{}, err
	}
	if err := ctx.Err(); err != nil {
		return SourceIdentity{}, err
	}
	return relation.Identity(primary)
}
