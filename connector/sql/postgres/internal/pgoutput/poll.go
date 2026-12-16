package pgoutput

import (
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"regexp"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgproto3"
)

var (
	errPoll         = xerror.New(xerror.KindUnavailable, "PGOUTPUT_POLL", "could not read the PostgreSQL replication stream")
	slotName        = regexp.MustCompile("^[a-z0-9_]{1,63}$")
	publicationName = regexp.MustCompile("^[a-z_][a-z0-9_]{0,62}$")
)

// Poll reads one bounded window. The caller authorizes the connection,
// holds the relation lock, controls DDL and rechecks the publication after
// the read. Poll closes the dedicated connection, even on failure.
//
// Under the session lock, progress must obtain the authorized Core claim
// for the inspected identity and return only its authenticated committed
// end. Keep the claim through disconnect. Never use a query-supplied LSN.
type Poll struct {
	Enrolled    SourceIdentity
	Relation    Relation
	Rows, Bytes int
}

func (p Poll) Read(ctx context.Context, conn *pgx.Conn, progress func(context.Context, SlotState) (uint64, error)) ([]Commit, error) {
	if conn == nil {
		return nil, errPoll
	}
	ctx, cancel := context.WithTimeout(ctx, maxDuration)
	defer cancel()
	defer func() { _ = conn.Close(ctx) }()
	if !providercall.HasCheck(ctx) || progress == nil || conn.IsClosed() ||
		conn.Config().MaxProtocolMessageBodyLen <= 0 || conn.Config().MaxProtocolMessageBodyLen > maxBytes ||
		!slotName.MatchString(p.Enrolled.Slot) || !publicationName.MatchString(p.Relation.publicationName) ||
		p.Rows < 1 || p.Rows > maxRows || p.Bytes < 1 || p.Bytes > maxBytes {
		return nil, ErrWindow
	}
	if err := providercall.CheckDispatch(ctx); err != nil {
		return nil, err
	}
	if err := LockReader(ctx, conn, p.Enrolled.Slot); err != nil {
		return nil, err
	}
	if err := providercall.CheckDispatch(ctx); err != nil {
		return nil, err
	}
	table := p.Relation.Snapshot
	if err := CheckCaptureAccess(ctx, conn, table.Schema, table.Table); err != nil {
		return nil, err
	}
	if err := providercall.CheckDispatch(ctx); err != nil {
		return nil, err
	}
	state, err := InspectSlot(ctx, conn, p.Enrolled.Slot)
	if err != nil {
		return nil, err
	}
	current, err := p.inspect(ctx, conn)
	if err != nil {
		return nil, err
	}
	identity, err := current.Identity(state.Primary)
	if err != nil || identity != p.Enrolled {
		return nil, errSource
	}
	saved, err := progress(ctx, state)
	if err != nil {
		return nil, err
	}
	if saved < state.Confirmed || saved > state.Flushed {
		return nil, errSource
	}
	window := Window{After: saved, Through: state.Flushed, Rows: p.Rows, Bytes: p.Bytes, Relation: current.Message}
	// The protocol command has no bind parameters. Both names are restricted
	// above and the slot is quoted to support names starting with a digit.
	command := fmt.Sprintf("START_REPLICATION SLOT \"%s\" LOGICAL %X/%X (proto_version '1', publication_names '%s')",
		identity.Slot, saved>>32, saved&0xffffffff, p.Relation.publicationName)
	if err := send(ctx, conn, &pgproto3.Query{String: command}); err != nil {
		return nil, err
	}
	msg, err := conn.PgConn().ReceiveMessage(ctx)
	if err != nil {
		return nil, errPoll.With(err)
	}
	if _, ok := msg.(*pgproto3.CopyBothResponse); !ok {
		return nil, ErrProtocol
	}
	if err := feedback(ctx, conn, saved); err != nil {
		return nil, err
	}
	batch, err := window.ReadStream(ctx, current, func(ctx context.Context) ([]byte, error) {
		msg, err := conn.PgConn().ReceiveMessage(ctx)
		if err != nil {
			return nil, errPoll.With(err)
		}
		copyData, ok := msg.(*pgproto3.CopyData)
		if !ok {
			return nil, ErrProtocol
		}
		data := copyData.Data
		if len(data) == 18 && data[0] == 'k' && data[17] == 1 {
			if err := feedback(ctx, conn, saved); err != nil {
				return nil, err
			}
		}
		return data, nil
	})
	if err != nil {
		return nil, err
	}
	return finish(ctx, batch)
}

func finish(ctx context.Context, batch []Commit) ([]Commit, error) {
	if err := providercall.Check(ctx); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return batch, nil
}

// Check the actual replication database, even if the caller's catalog
// connection saw the expected table.
func (p Poll) inspect(ctx context.Context, conn *pgx.Conn) (Relation, error) {
	if err := providercall.CheckDispatch(ctx); err != nil {
		return Relation{}, err
	}
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return Relation{}, errPoll.With(err)
	}
	table := p.Relation.Snapshot
	current, err := InspectRelation(ctx, tx, p.Relation.publicationName, table.Schema, table.Table)
	closeErr := tx.Rollback(ctx)
	if err != nil {
		return Relation{}, err
	}
	if closeErr != nil {
		return Relation{}, errPoll.With(closeErr)
	}
	return current, current.Check(p.Relation)
}

func send(ctx context.Context, conn *pgx.Conn, msg pgproto3.FrontendMessage) error {
	if err := providercall.CheckDispatch(ctx); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	f := conn.PgConn().Frontend()
	f.Send(msg)
	return flush(ctx, conn.PgConn().Conn(), f.Flush)
}

// Frontend.Flush writes directly to the socket, outside pgx's context watcher.
func flush(ctx context.Context, socket net.Conn, write func() error) error {
	deadline, _ := ctx.Deadline()
	if err := socket.SetWriteDeadline(deadline); err != nil {
		return errPoll.With(err)
	}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(done)
		_ = socket.SetWriteDeadline(time.Now())
	})
	err := write()
	if !stop() {
		<-done
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		return errPoll.With(err)
	}
	return nil
}

func feedback(ctx context.Context, conn *pgx.Conn, saved uint64) error {
	status := make([]byte, 34)
	status[0] = 'r'
	for _, offset := range []int{1, 9, 17} {
		binary.BigEndian.PutUint64(status[offset:], saved)
	}
	// PostgreSQL counts microseconds since 2000-01-01 UTC.
	micros := time.Now().UnixMicro() - 946684800000000
	if _, err := binary.Encode(status[25:33], binary.BigEndian, micros); err != nil {
		return errPoll.With(err)
	}
	return send(ctx, conn, &pgproto3.CopyData{Data: status})
}
