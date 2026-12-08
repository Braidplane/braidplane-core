package notifications

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
)

// ClaimValidationEmailDelivery claims a stored recipient attempt, with retries only after a known failure.
func ClaimValidationEmailDelivery(ctx context.Context, db postgres.DBTX, params ClaimConnectionDeliveryParams) (ConnectionDeliveryClaim, error) {
	row, err := dbgen.New(db).ClaimValidationEmailDelivery(ctx, dbgen.ClaimValidationEmailDeliveryParams{
		OrgSlug: params.OrgSlug, RecordSlug: params.RecordSlug, AttemptSlug: params.AttemptSlug,
		DestinationSlug: params.DestinationSlug, PolicySlug: params.AlertPolicySlug,
		Now: postgres.ToTimestamptz(params.Now), LeaseUntil: postgres.ToTimestamptz(params.LeaseUntil),
	})
	if xerror.Is(err, pgx.ErrNoRows) {
		return ConnectionDeliveryClaim{}, ErrDeliveryNotFound.With(err)
	}
	if err != nil {
		return ConnectionDeliveryClaim{}, xerror.Wrapf("claim validation email delivery: %w", err)
	}
	status, err := model.AlertDeliveryAttemptStatusString(row.Status)
	if err != nil {
		return ConnectionDeliveryClaim{}, ErrDeliveryInvalidInput.With(err)
	}
	return ConnectionDeliveryClaim{
		Slug: row.Slug, ProviderAttempt: int(row.ProviderAttempt), Status: status,
		JobState: row.JobState, Acquired: row.Acquired,
		LeaseUntil: postgres.FromNullableTimestamptz(row.DeliveryLeaseUntil), RetryAfterAt: postgres.FromNullableTimestamptz(row.RetryAfterAt),
	}, nil
}

// ReconcileRefusedValidationEmail records the outcome unless a live sender still owns the attempt.
func ReconcileRefusedValidationEmail(ctx context.Context, db postgres.DBTX, jobID int64, now time.Time) (*time.Time, error) {
	activeLease, err := dbgen.New(db).ReconcileRefusedValidationEmail(ctx, dbgen.ReconcileRefusedValidationEmailParams{
		JobID: jobID, Now: postgres.ToTimestamptz(now),
	})
	if err != nil {
		return nil, xerror.Wrapf("record delegated email refusal: %w", err)
	}
	return postgres.FromNullableTimestamptz(activeLease), nil
}
