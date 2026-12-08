package proofevidencesvc

import (
	"context"
	"encoding/json"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/proofevidence"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/proofobservations"
)

const reviewKind = "proof-observation-review-v1"

// Review contains the protected canonical request and its original public target selector.
// A review locator cannot be opened as an intent token.
type Review struct {
	Intent
	Selector json.RawMessage
}

func (s *Ledger) StoreReview(ctx context.Context, scope proofobservations.Scope, review Review) error {
	review.Kind = reviewKind
	if !review.belongsTo(scope, review.Actor, review.Request.JobID) {
		return proofevidence.ErrAuthorizationDenied
	}
	raw, err := json.Marshal(review)
	if err != nil {
		return proofevidence.ErrAuthorizationDenied
	}
	defer clear(raw)
	if len(raw) > 16000 {
		return proofevidence.ErrAuthorizationDenied
	}
	encrypted, err := s.evidenceCipher.Encrypt(raw)
	if err != nil {
		return proofevidence.ErrAuthorizationDenied
	}
	return s.txm.RunInTx(ctx, func(ctx context.Context, db postgres.DBTX) error {
		return s.repo.CreateReview(ctx, db, scope, review.Actor, review.Request.JobID, review.Request.PolicyVersion, encrypted, review.ExpiresAt)
	})
}

func (s *Ledger) FindReview(ctx context.Context, scope proofobservations.Scope, actor, locator slug.Slug) (*Review, error) {
	encrypted, err := postgres.InRead(ctx, s.txm, func(ctx context.Context, db postgres.DBTX) ([]byte, error) {
		return s.repo.FindReview(ctx, db, scope, actor, locator)
	})
	if err != nil {
		return nil, err
	}
	raw, err := s.evidenceCipher.Decrypt(encrypted)
	if err != nil {
		return nil, proofevidence.ErrAuthorizationDenied
	}
	defer clear(raw)
	var review Review
	if json.Unmarshal(raw, &review) != nil || !review.belongsTo(scope, actor, locator) {
		return nil, proofevidence.ErrAuthorizationDenied
	}
	return &review, nil
}

func (r Review) belongsTo(scope proofobservations.Scope, actor, locator slug.Slug) bool {
	now := time.Now()
	return r.Kind == reviewKind && actor != "" && locator != "" && r.Actor == actor && r.Request.JobID == locator &&
		r.Request.OrganizationSlug == scope.Organization && r.Request.ProjectSlug == scope.Project && r.Request.EnvironmentSlug == scope.Environment &&
		r.ExpiresAt.After(now) && !r.ExpiresAt.After(now.Add(time.Minute)) && json.Valid(r.Selector) && matchesRequest(r.Target, r.Request)
}
