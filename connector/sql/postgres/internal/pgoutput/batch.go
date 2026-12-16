// Package pgoutput groups PostgreSQL v1 logical replication messages.
// Poll owns the replication connection. Core owns the durable checkpoint.
package pgoutput

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

const (
	maxRows     = 10_000
	maxBytes    = 8 << 20
	maxDuration = 30 * time.Second
)

var (
	ErrWindow   = xerror.New(xerror.KindInvalidInput, "PGOUTPUT_WINDOW", "invalid pgoutput capture window")
	ErrProtocol = xerror.New(xerror.KindInvalidInput, "PGOUTPUT_PROTOCOL", "unexpected pgoutput transaction or relation")
	ErrTooLarge = xerror.New(xerror.KindInvalidInput, "PGOUTPUT_LIMIT", "first pgoutput transaction exceeds capture limits")
)

// Window bounds one read. Relation is the exact expected Relation message
// for the enrolled table. Both positions are transaction end positions or
// WAL boundaries. A transaction ending at Through fits.
type Window struct {
	After, Through uint64
	Relation       []byte
	Rows, Bytes    int
}

// Transaction owns copies of its raw DML messages. The caller must validate
// tuple contents and durably capture every change before saving End.
type Transaction struct {
	End     uint64
	Changes [][]byte
}

// Read accepts one length-limited message per call. The reader must honor
// the context, strip replication envelopes and keepalives, and return io.EOF
// only at a known clean boundary. Transport failures invalidate the batch.
// Byte limits include Begin, Relation and Commit. No partial transaction
// escapes, even when the last Commit itself exceeds the byte limit.
func (w Window) Read(ctx context.Context, next func(context.Context) ([]byte, error)) ([]Transaction, error) {
	if w.After == 0 || w.Through < w.After || w.Rows < 1 || w.Rows > maxRows || w.Bytes < 1 || w.Bytes > maxBytes ||
		len(w.Relation) < 6 || len(w.Relation) > maxBytes || w.Relation[0] != 'R' || binary.BigEndian.Uint32(w.Relation[1:]) == 0 {
		return nil, ErrWindow
	}
	ctx, cancel := context.WithTimeout(ctx, maxDuration)
	defer cancel()
	var b batch
	for w.After < w.Through {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		msg, err := next(ctx)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if err == io.EOF { //nolint:errorlint // Only bare EOF signals a clean boundary. A wrapped EOF is a read failure.
			if b.final != 0 {
				return nil, io.ErrUnexpectedEOF
			}
			break
		}
		if err != nil {
			return nil, err
		}
		done, err := b.accept(&w, msg)
		if err != nil {
			return nil, err
		}
		if done {
			break
		}
	}
	return b.committed, nil
}

type batch struct {
	committed    []Transaction
	changes      [][]byte
	final        uint64
	relationSeen bool
}

func (b *batch) accept(w *Window, msg []byte) (bool, error) {
	if len(msg) == 0 {
		return false, ErrProtocol
	}
	if msg[0] == 'B' {
		if b.final != 0 || len(msg) != 21 {
			return false, ErrProtocol
		}
		b.final = binary.BigEndian.Uint64(msg[1:])
		if b.final < w.After {
			return false, ErrProtocol
		}
		// The end of the commit record must follow its start.
		if b.final >= w.Through {
			return true, nil
		}
	} else if b.final == 0 {
		return false, ErrProtocol
	}
	if len(msg) > w.Bytes {
		return b.limit()
	}
	w.Bytes -= len(msg)
	switch msg[0] {
	case 'B':
		return false, nil
	case 'R':
		if !bytes.Equal(msg, w.Relation) {
			return false, ErrProtocol
		}
		b.relationSeen = true
	case 'I', 'U', 'D':
		if !b.relationSeen || len(msg) < 6 || !bytes.Equal(msg[1:5], w.Relation[1:5]) {
			return false, ErrProtocol
		}
		if w.Rows == 0 {
			return b.limit()
		}
		w.Rows--
		b.changes = append(b.changes, bytes.Clone(msg))
	case 'C':
		if len(msg) != 26 || msg[1] != 0 || binary.BigEndian.Uint64(msg[2:]) != b.final || len(b.changes) == 0 {
			return false, ErrProtocol
		}
		end := binary.BigEndian.Uint64(msg[10:])
		if end <= b.final {
			return false, ErrProtocol
		}
		if end > w.Through {
			return true, nil
		}
		b.committed = append(b.committed, Transaction{End: end, Changes: b.changes})
		w.After = end
		b.final, b.changes = 0, nil
		return w.Rows == 0 || w.Bytes == 0, nil
	default:
		return false, ErrProtocol
	}
	return false, nil
}

func (b *batch) limit() (bool, error) {
	if len(b.committed) == 0 {
		return false, ErrTooLarge
	}
	return true, nil
}
