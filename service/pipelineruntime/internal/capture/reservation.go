package capture

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/postgrescapture"
)

// ReserveSnapshot runs under the source lock after operator approval and
// before creating a new slot. Keep the claim through snapshot delivery.
// Failure requires explicit setup with a fresh name. Discarding the reader
// releases its token but never makes an abandoned slot available for reuse.
func (s *Store) ReserveSnapshot(ctx context.Context, owner postgrescapture.Owner, run postgrescapture.Run) (Reader, [16]byte, error) {
	if s == nil || postgres.HasTransaction(ctx) || !providercall.HasCheck(ctx) {
		return Reader{}, [16]byte{}, errCapture
	}
	if err := providercall.Check(ctx); err != nil {
		return Reader{}, [16]byte{}, err
	}
	key, err := postgres.InTx(ctx, s.txm, func(txCtx context.Context, db postgres.DBTX) (postgrescapture.ClaimKey, error) {
		generation, err := postgrescapture.Enroll(txCtx, db, owner)
		if err != nil {
			return postgrescapture.ClaimKey{}, err
		}
		if err := postgrescapture.VerifyScope(txCtx, db, owner, generation, run); err != nil {
			return postgrescapture.ClaimKey{}, err
		}
		token, err := postgrescapture.Claim(txCtx, db, owner, generation)
		if err != nil {
			return postgrescapture.ClaimKey{}, err
		}
		return postgrescapture.ClaimKey{OrganizationID: owner.OrganizationID, Generation: generation, Token: token}, nil
	})
	if err != nil {
		return Reader{}, [16]byte{}, err
	}
	r := Reader{store: s, key: key, initial: true}
	if err = providercall.Check(ctx); err == nil {
		err = ctx.Err()
	}
	if err != nil {
		return Reader{}, [16]byte{}, xerror.Join(err, r.Discard(ctx))
	}
	return r, key.Generation, nil
}
