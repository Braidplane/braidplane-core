// Package capture protects private PostgreSQL batches across reader claims.
// The runner owns authorization, delivery and the terminal transaction.
package capture

import (
	"bytes"
	"context"
	"encoding/binary"
	"strconv"

	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/postgrescapture"
)

var errCapture = xerror.New(xerror.KindInternal, "POSTGRES_CAPTURE_BATCH", "could not verify the PostgreSQL capture batch")

// Batch contains a complete encoded snapshot or whole committed transactions.
type Batch struct {
	End  uint64
	Data []byte
}

type Store struct {
	txm    postgres.TransactionManager
	cipher crypto.AES256
}

func New(txm postgres.TransactionManager, cipher crypto.AES256) (*Store, error) {
	if txm == nil || cipher == nil {
		return nil, errCapture
	}
	return &Store{txm: txm, cipher: cipher}, nil
}

// The authenticated prefix binds a batch to its durable owner and position.
// A new read uses a different claim token for the same generation.
func prefix(key postgrescapture.ClaimKey, end uint64) []byte {
	p := strconv.AppendInt([]byte("postgres-capture/v1\x00"), int64(key.OrganizationID), 10)
	p = append(p, 0)
	p = append(p, key.Generation[:]...)
	return binary.BigEndian.AppendUint64(p, end)
}

func fitsCheckpoint(key postgrescapture.ClaimKey, expected uint64, batch Batch) bool {
	const overhead = 12 + 16 // AES-GCM nonce and tag
	return key.OrganizationID > 0 && batch.End > expected && len(batch.Data) > 0 && len(batch.Data) <= (16<<20)-overhead-len(prefix(key, batch.End))
}

// Save joins the transaction that records successful delivery. It cannot
// create a standalone commit or return a position for feedback.
func (s *Store) Save(ctx context.Context, key postgrescapture.ClaimKey, expected uint64, batch Batch) error {
	if !postgres.HasTransaction(ctx) || !fitsCheckpoint(key, expected, batch) {
		return errCapture
	}
	plain := prefix(key, batch.End)
	plain = append(plain, batch.Data...)
	defer clear(plain)
	encrypted, err := s.cipher.Encrypt(plain)
	if err != nil {
		return errCapture.With(err)
	}
	return s.txm.RunInTx(ctx, func(ctx context.Context, db postgres.DBTX) error {
		return postgrescapture.Save(ctx, db, key, expected, postgrescapture.Checkpoint{End: batch.End, Ciphertext: encrypted})
	})
}

// Committed reads in a fresh transaction. An empty result means the owner
// has no saved snapshot and cannot send feedback.
func (s *Store) Committed(ctx context.Context, key postgrescapture.ClaimKey) (Batch, error) {
	if postgres.HasTransaction(ctx) || key.OrganizationID <= 0 {
		return Batch{}, errCapture
	}
	saved, err := postgres.InTx(ctx, s.txm, func(ctx context.Context, db postgres.DBTX) (postgrescapture.Checkpoint, error) {
		return postgrescapture.Read(ctx, db, key)
	})
	if err != nil || saved.End == 0 {
		return Batch{}, err
	}
	return s.open(key, saved)
}

func (s *Store) open(key postgrescapture.ClaimKey, saved postgrescapture.Checkpoint) (Batch, error) {
	plain, err := s.cipher.Decrypt(saved.Ciphertext)
	if err != nil {
		return Batch{}, errCapture.With(err)
	}
	data, ok := bytes.CutPrefix(plain, prefix(key, saved.End))
	if !ok || len(data) == 0 {
		clear(plain)
		return Batch{}, errCapture
	}
	return Batch{End: saved.End, Data: data}, nil
}

// Inspection is valid only after the inspection transaction commits.
type Inspection struct {
	prior postgrescapture.Recovery
}

// End is for the source continuity check only. Never send it as feedback.
func (i Inspection) End() uint64 { return i.prior.End() }

// InspectRecovery cannot share a transaction with an uncommitted save.
func (s *Store) InspectRecovery(ctx context.Context, owner postgrescapture.Owner, generation [16]byte) (Inspection, error) {
	if postgres.HasTransaction(ctx) {
		return Inspection{}, errCapture
	}
	return postgres.InTx(ctx, s.txm, func(ctx context.Context, db postgres.DBTX) (Inspection, error) {
		prior, err := postgrescapture.InspectRecovery(ctx, db, owner, generation)
		return Inspection{prior: prior}, err
	})
}

// Recover replaces one explicitly selected orphan after the operator has
// stopped its worker. The caller must hold the source session lock, verify
// the observed owner and authorize this operation. Check continuity against
// prior.End() on that same session. Never call this on an ordinary retry.
//
// A save can finish between inspection and acquiring the owner row. Read
// again after fencing the old token and roll back on any change. Only a
// separate Committed read can supply progress for replication feedback.
func (s *Store) Recover(ctx context.Context, observed postgrescapture.Owner, prior Inspection) (postgrescapture.ClaimKey, error) {
	if postgres.HasTransaction(ctx) || prior.End() == 0 {
		return postgrescapture.ClaimKey{}, errCapture
	}
	return postgres.InTx(ctx, s.txm, func(ctx context.Context, db postgres.DBTX) (postgrescapture.ClaimKey, error) {
		key, err := postgrescapture.ReplaceClaim(ctx, db, observed, prior.prior)
		if err != nil {
			return postgrescapture.ClaimKey{}, err
		}
		saved, err := postgrescapture.LockRecovery(ctx, db, key)
		if err != nil {
			return postgrescapture.ClaimKey{}, err
		}
		if saved.End != prior.End() {
			return postgrescapture.ClaimKey{}, errCapture
		}
		batch, err := s.open(key, saved)
		if err != nil {
			return postgrescapture.ClaimKey{}, err
		}
		clear(batch.Data)
		return key, nil
	})
}
