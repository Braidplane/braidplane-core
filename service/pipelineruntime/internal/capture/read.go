package capture

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/postgrescapture"
)

// Source calls progress synchronously once under the verified slot lock,
// passing its authorized child context. It disconnects before returning.
type Source func(ctx context.Context, progress func(context.Context) (uint64, error)) (result.SQLResult, Batch, error)

// Read keeps the claim only for a nonempty delivery. The caller must commit
// it with the successful run or discard it after a failed delivery.
func (s *Store) Read(ctx context.Context, owner postgrescapture.Owner, generation [16]byte, run postgrescapture.Run, read Source) (rows result.SQLResult, pending *Delivery, err error) {
	if s == nil || read == nil || run.Slug == "" || owner.OrganizationID <= 0 || owner.SourceStepSlug == "" || generation == [16]byte{} || postgres.HasTransaction(ctx) || !providercall.HasCheck(ctx) {
		return result.SQLResult{}, nil, errCapture
	}
	if err = ctx.Err(); err != nil {
		return result.SQLResult{}, nil, err
	}
	if err = providercall.CheckDispatch(ctx); err != nil {
		return result.SQLResult{}, nil, err
	}

	verify := func(ctx context.Context, key postgrescapture.ClaimKey) error {
		return s.txm.RunRead(ctx, func(ctx context.Context, db postgres.DBTX) error {
			return postgrescapture.VerifyScope(ctx, db, owner, key, run)
		})
	}
	if err = verify(ctx, postgrescapture.ClaimKey{OrganizationID: owner.OrganizationID, Generation: generation}); err != nil {
		return result.SQLResult{}, nil, err
	}
	if err = providercall.CheckDispatch(ctx); err != nil {
		return result.SQLResult{}, nil, err
	}
	var reader Reader
	var claimErr error
	called := false
	progress := func(child context.Context) (uint64, error) {
		if called {
			claimErr = errCapture
			return 0, claimErr
		}
		called = true
		if claimErr = ctx.Err(); claimErr == nil {
			claimErr = providercall.Check(ctx)
		}
		if claimErr == nil {
			claimErr = child.Err()
		}
		if claimErr == nil {
			reader, claimErr = s.Resume(child, owner, generation)
		}
		if claimErr == nil {
			claimErr = verify(child, reader.key)
		}
		if claimErr == nil {
			claimErr = providercall.Check(child)
		}
		if claimErr != nil {
			return 0, claimErr
		}
		return reader.End(), nil
	}
	defer func() {
		if pending == nil && reader.End() != 0 {
			if cleanup := reader.Discard(ctx); cleanup != nil {
				rows = result.SQLResult{}
				err = xerror.Join(err, cleanup)
			}
		}
	}()
	// A replacement reader can fence this token after progress returns.
	guarded := providercall.WithAdditionalCheck(ctx, func(child context.Context) error {
		if reader.store == nil {
			return nil
		}
		return verify(child, reader.key)
	})
	rows, batch, err := read(guarded, progress)
	called = true // Do not allow a retained callback to acquire a new claim.
	if err != nil {
		return result.SQLResult{}, nil, err
	}
	if claimErr != nil {
		return result.SQLResult{}, nil, claimErr
	}
	if reader.End() == 0 || rows.RowCount != len(rows.Rows) {
		return result.SQLResult{}, nil, errCapture
	}
	if err = verify(ctx, reader.key); err != nil {
		return result.SQLResult{}, nil, err
	}
	if err = providercall.Check(ctx); err != nil {
		return result.SQLResult{}, nil, err
	}
	if err = ctx.Err(); err != nil {
		return result.SQLResult{}, nil, err
	}
	if rows.RowCount == 0 && batch.End == 0 && len(batch.Data) == 0 {
		return rows, nil, nil
	}
	if rows.RowCount == 0 || batch.End <= reader.End() || len(batch.Data) == 0 {
		return result.SQLResult{}, nil, errCapture
	}
	return rows, &Delivery{Reader: reader, Batch: batch, RunSlug: run.Slug, Step: run.Step}, nil
}
