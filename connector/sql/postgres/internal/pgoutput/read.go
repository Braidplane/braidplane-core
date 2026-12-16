package pgoutput

import (
	"context"

	"github.com/jackc/pgx/v5"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
)

// Batch pairs complete changes for delivery with the private checkpoint.
// An idle read returns the zero value and leaves the checkpoint unchanged.
type Batch struct {
	Commits []Commit
	Data    []byte
	End     uint64
}

// Read holds a table lock on guard while stream is in replication mode.
// Both connections must use replication=database. The caller retains the
// claim through delivery or discards it after any failure or empty read.
// Catalog checks cannot detect a change that an operator has undone.
func (p Poll) Read(ctx context.Context, guard, stream *pgx.Conn, progress func(context.Context, SlotState) (uint64, error)) (Batch, error) {
	ctx, cancel := context.WithTimeout(ctx, maxDuration)
	defer cancel()
	if guard != nil {
		defer func() { _ = guard.Close(ctx) }()
	}
	if stream != nil {
		defer func() { _ = stream.Close(ctx) }()
	}
	if guard == nil || stream == nil || guard == stream || guard.IsClosed() || stream.IsClosed() || progress == nil ||
		!providercall.HasCheck(ctx) || guard.Config().RuntimeParams["replication"] != "database" ||
		guard.Config().User != stream.Config().User || guard.Config().MaxProtocolMessageBodyLen <= 0 ||
		guard.Config().MaxProtocolMessageBodyLen > maxBytes {
		return Batch{}, ErrWindow
	}

	var tx pgx.Tx
	var primary Primary
	var after uint64
	commits, err := p.read(ctx, stream, func(ctx context.Context, state SlotState) (uint64, error) {
		if err := providercall.CheckDispatch(ctx); err != nil {
			return 0, err
		}
		actual, err := InspectSlot(ctx, guard, state.Primary.Slot)
		if err != nil {
			return 0, err
		}
		if actual.Primary != state.Primary || actual.Confirmed != state.Confirmed {
			return 0, errSource
		}
		primary = actual.Primary
		if err := providercall.CheckDispatch(ctx); err != nil {
			return 0, err
		}
		// Read committed keeps the lock but gives the final inspection a
		// fresh view of publication membership and enabled operations.
		tx, err = guard.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted, AccessMode: pgx.ReadOnly})
		if err != nil {
			return 0, errPoll.With(err)
		}
		if _, err := p.checkTable(ctx, tx); err != nil {
			return 0, err
		}
		after, err = progress(ctx, state)
		return after, err
	})
	if err != nil {
		return Batch{}, err
	}
	current, err := p.checkTable(ctx, tx)
	if err != nil {
		return Batch{}, err
	}
	if err := providercall.CheckDispatch(ctx); err != nil {
		return Batch{}, err
	}
	if err := CheckCaptureAccess(ctx, guard, current.Snapshot.Schema, current.Snapshot.Table); err != nil {
		return Batch{}, err
	}
	var batch Batch
	if len(commits) > 0 {
		batch.Commits = commits
		batch.Data, batch.End, err = current.EncodeChanges(primary, after, commits)
		if err != nil {
			return Batch{}, err
		}
	}
	if err := tx.Rollback(ctx); err != nil {
		return Batch{}, errPoll.With(err)
	}
	if err := providercall.Check(ctx); err != nil {
		return Batch{}, err
	}
	if err := ctx.Err(); err != nil {
		return Batch{}, err
	}
	return batch, nil
}

func (p Poll) checkTable(ctx context.Context, tx pgx.Tx) (Relation, error) {
	if err := providercall.CheckDispatch(ctx); err != nil {
		return Relation{}, err
	}
	t := p.Relation.Snapshot
	current, err := InspectRelation(ctx, tx, p.Relation.publicationName, t.Schema, t.Table)
	if err != nil {
		return Relation{}, err
	}
	return current, current.Check(p.Relation)
}
