package proofobservations

import (
	"context"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
)

func (*Repository) CreateReview(ctx context.Context, db postgres.DBTX, scope Scope, user, review slug.Slug, policy string, encrypted []byte, expires time.Time) error {
	_, err := dbgen.New(db).CreateProofObservationReview(ctx, dbgen.CreateProofObservationReviewParams{
		OrgSlug: scope.Organization, ProjectSlug: scope.Project, EnvironmentSlug: scope.Environment,
		UserSlug: user, ReviewSlug: review, PolicyVersion: policy, EncryptedReview: encrypted, ExpiresAt: postgres.ToTimestamptz(expires),
	})
	if err != nil {
		return mapError(err)
	}
	return nil
}

func (*Repository) FindReview(ctx context.Context, db postgres.DBTX, scope Scope, user, review slug.Slug) ([]byte, error) {
	encrypted, err := dbgen.New(db).FindProofObservationReview(ctx, dbgen.FindProofObservationReviewParams{
		OrgSlug: scope.Organization, ProjectSlug: scope.Project, EnvironmentSlug: scope.Environment,
		UserSlug: user, ReviewSlug: review,
	})
	if err != nil {
		return nil, mapError(err)
	}
	return encrypted, nil
}

func (*Repository) DeleteExpiredReviews(ctx context.Context, db postgres.DBTX) (int64, error) {
	count, err := dbgen.New(db).DeleteExpiredProofObservationReviews(ctx)
	return count, mapError(err)
}
