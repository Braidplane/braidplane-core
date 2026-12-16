package capture

import (
	"context"

	"github.com/Braidplane/braidplane-core/connector"
	adapter "github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/postgrescapture"
)

// StartPostgres is only for explicit setup. The dispatcher must authorize
// this exact assignment, pass the digest confirmed by the operator and
// resolve its login. If a copy fails after slot creation, keep the
// reservation for the operator to inspect.
func (s *Store) StartPostgres(ctx context.Context, manager *connector.Manager, p Assignment, confirmedDigest string, credentials []byte) (result.SQLResult, *Delivery, error) {
	if s == nil || manager == nil || !p.matches() || p.Limits.ReadOnly || postgres.HasTransaction(ctx) || !providercall.HasCheck(ctx) {
		return result.SQLResult{}, nil, postgrescapture.ErrOwnership
	}
	if err := providercall.CheckDispatch(ctx); err != nil {
		return result.SQLResult{}, nil, err
	}
	if confirmedDigest == "" || confirmedDigest != p.SetupReviewDigest() {
		return result.SQLResult{}, nil, ErrSetupReview
	}
	config, err := s.sourceConfig(ctx, p, true)
	if err != nil {
		return result.SQLResult{}, nil, err
	}
	setup := adapter.CaptureSetup{Schema: p.Source.Schema, Table: p.Source.Table, Publication: p.Source.Publication, Slot: p.Source.Slot}
	var reader Reader
	// Once the reservation commits, recheck its token and physical binding
	// at the adapter's dispatch points, including immediately before CREATE.
	guarded := providercall.WithAdditionalCheck(ctx, func(child context.Context) error {
		if reader.store == nil {
			return nil
		}
		return s.txm.RunRead(child, func(child context.Context, db postgres.DBTX) error {
			if _, err := p.checkSource(child, db, true); err != nil {
				return err
			}
			return postgrescapture.VerifyScope(child, db, p.Owner, reader.key, p.Run)
		})
	})
	observed, err := manager.StartPostgresCapture(guarded, p.Identity, config, credentials, setup, p.Limits, func(child context.Context, source adapter.CaptureSource) error {
		if source != p.Source || reader.store != nil {
			return postgrescapture.ErrOwnership
		}
		if _, err := s.sourceConfig(child, p, true); err != nil {
			return err
		}
		var reserveErr error
		reader, _, reserveErr = s.ReserveSnapshot(child, p.Owner, p.Run)
		return reserveErr
	})
	if reader.store == nil {
		if err == nil {
			err = errCapture
		}
		return result.SQLResult{}, nil, err
	}
	if err == nil {
		err = providercall.Check(guarded)
	}
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		clear(observed.Data)
		return result.SQLResult{}, nil, xerror.Join(err, reader.Discard(ctx))
	}
	return observed.Result, &Delivery{Reader: reader, Batch: Batch{End: observed.End, Data: observed.Data}, RunSlug: p.Run.Slug, Step: p.Run.Step}, nil
}

// Generation identifies the reservation for future polls. Resume still
// requires a committed snapshot and a new claim.
func (r Reader) Generation() [16]byte { return r.key.Generation }
