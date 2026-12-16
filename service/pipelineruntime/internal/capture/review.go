package capture

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"

	"github.com/Braidplane/braidplane-core/connector"
	adapter "github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/postgrescapture"
)

var ErrSetupReview = xerror.New(xerror.KindInvalidInput, "POSTGRES_CAPTURE_REVIEW", "review the PostgreSQL capture setup again before creating a slot")

// ReviewSetup pairs the broker preview with the run's current binding.
// The caller supplies the identity used for the preview and the limits for
// the proposed snapshot. Neither a login secret nor a slot is needed here.
func (s *Store) ReviewSetup(ctx context.Context, run postgrescapture.Run, id connector.RuntimeIdentity, source adapter.CaptureSource, limits types.ExecutionLimits) (Assignment, error) {
	if s == nil || postgres.HasTransaction(ctx) || !providercall.HasCheck(ctx) || limits.ReadOnly ||
		source.Schema == "" || source.Table == "" || source.Publication == "" {
		return Assignment{}, postgrescapture.ErrOwnership
	}
	if err := providercall.CheckDispatch(ctx); err != nil {
		return Assignment{}, err
	}
	p, err := postgres.InRead(ctx, s.txm, func(ctx context.Context, db postgres.DBTX) (Assignment, error) {
		owner, err := postgrescapture.SetupOwner(ctx, db, run, source.SystemID, source.Slot, source.Digest)
		if err != nil {
			return Assignment{}, err
		}
		p := Assignment{Owner: owner, Run: run, Identity: id, Source: source, Limits: limits}
		_, err = p.checkSource(ctx, db, true)
		return p, err
	})
	if err != nil {
		return Assignment{}, err
	}
	if err := providercall.CheckDispatch(ctx); err != nil {
		return Assignment{}, err
	}
	return p, nil
}

// SetupReviewDigest pins the assignment shown for confirmation. It does
// not authorize setup. The dispatcher must independently check permission.
func (p Assignment) SetupReviewDigest() string {
	data, err := json.Marshal(p)
	if err != nil {
		return ""
	}
	return fmt.Sprintf("sha256:%x", sha256.Sum256(append([]byte("postgres-capture/setup/v1\x00"), data...)))
}
