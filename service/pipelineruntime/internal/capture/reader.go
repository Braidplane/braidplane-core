package capture

import (
	"context"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/postgrescapture"
)

// Reader holds one committed claim from source inspection through delivery.
// The runner must close the replication connection before releasing the
// claim. Keep a single owner of this handle throughout the attempt.
type Reader struct {
	store   *Store
	key     postgrescapture.ClaimKey
	end     uint64
	initial bool
}

// Resume runs under the source session lock with an inspected owner. Only
// a separate committed read can authorize progress. An uninitialized slot
// needs explicit setup, never an automatic snapshot on a retry.
func (s *Store) Resume(ctx context.Context, owner postgrescapture.Owner, generation [16]byte) (Reader, error) {
	if postgres.HasTransaction(ctx) || !providercall.HasCheck(ctx) {
		return Reader{}, errCapture
	}
	if err := providercall.Check(ctx); err != nil {
		return Reader{}, err
	}
	token, err := postgres.InTx(ctx, s.txm, func(ctx context.Context, db postgres.DBTX) ([16]byte, error) {
		return postgrescapture.Claim(ctx, db, owner, generation)
	})
	if err != nil {
		return Reader{}, err
	}
	r := Reader{store: s, key: postgrescapture.ClaimKey{OrganizationID: owner.OrganizationID, Generation: generation, Token: token}}
	b, err := s.Committed(ctx, r.key)
	clear(b.Data)
	if err == nil && b.End == 0 {
		err = errCapture
	}
	if err == nil {
		err = providercall.Check(ctx)
	}
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		// No provider feedback has been authorized. Clean up this token
		// even if the request was canceled after the claim committed.
		if cleanupErr := r.Discard(ctx); cleanupErr != nil {
			return Reader{}, cleanupErr
		}
		return Reader{}, err
	}
	r.end = b.End
	return r, nil
}

// End is zero during setup and must never authorize replication then.
// Otherwise it is the prior committed checkpoint. Verify source continuity and
// recheck dispatch authority before sending feedback on this attempt.
func (r Reader) End() uint64 { return r.end }

// Complete joins the runner's successful delivery transaction after source
// disconnect. The caller must propagate any error to roll back that entire
// transaction. Rollback retains this claim and the previous checkpoint.
func (r Reader) Complete(ctx context.Context, batch Batch) error {
	if r.store == nil || (r.end == 0 && !r.initial) || !postgres.HasTransaction(ctx) {
		return errCapture
	}
	return r.store.txm.RunInTx(ctx, func(ctx context.Context, db postgres.DBTX) error {
		if err := r.store.Save(ctx, r.key, r.end, batch); err != nil {
			return err
		}
		return r.release(ctx, db)
	})
}

func (r Reader) release(ctx context.Context, db postgres.DBTX) error {
	return postgrescapture.Release(ctx, db, r.key.OrganizationID, r.key.Generation, r.key.Token)
}

// Discard releases an idle or failed attempt after disconnect and rollback.
// A stale token cannot release a replacement reader.
func (r Reader) Discard(ctx context.Context) error {
	if r.store == nil || postgres.HasTransaction(ctx) {
		return errCapture
	}
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	// Revoked request authority must stop reads and saves, but cannot
	// prevent surrender of this exact tenant, generation and token.
	return r.store.txm.RunInTx(postgres.WithoutTransactionChecks(cleanup), r.release)
}
