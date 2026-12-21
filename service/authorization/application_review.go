package authorization

import (
	"context"
	"time"

	"github.com/Braidplane/braidplane-core/postgres"
)

// ApplicationReview is the server-side binding for a pending first-party
// confirmation. The request digest covers the revision, projection and inputs.
// The owner consumes the review in the same transaction as the protected action.
type ApplicationReview struct {
	Access  ApplicationAccess
	Digest  string
	Expires time.Time
}

// Confirm checks the original grant and a separate, authenticated browser
// session. RunRead applies the issuer's transaction check for expiry and
// revocation even when the policy resolver needs no further database reads.
func (r ApplicationReview) Confirm(delegated, browser context.Context, txm postgres.TransactionManager, policy Service, session ApplicationAccess, digest string) error {
	a := r.Access
	if txm == nil || digest == "" || digest != r.Digest || !time.Now().Before(r.Expires) ||
		a.Source != SourceDelegatedUser || session.Source != SourceSession ||
		session.User != a.User || session.PrincipalID != a.PrincipalID || session.Organization != a.Organization ||
		session.OrganizationID != a.OrganizationID || session.Operation != a.Operation || session.Application != a.Application ||
		session.Project != a.Project || session.Environment != a.Environment || session.EnvironmentID != a.EnvironmentID {
		return ErrApplicationUnavailable
	}
	direct := a
	direct.Source = SourceSession
	direct.CredentialRevision = ""
	if direct.CheckCurrent(browser, txm, policy) != nil || a.CheckCurrent(delegated, txm, policy) != nil ||
		!time.Now().Before(r.Expires) {
		return ErrApplicationUnavailable
	}
	return nil
}

// VisibleAttempts filters before returning selectors or counts. Callers must
// check the complete pair again when reading, inspecting or exporting.
func (a ApplicationAccess) VisibleAttempts(ctx context.Context, txm postgres.TransactionManager, policy Service) []ApplicationTarget {
	if a.Operation != "listApplicationAttempts" || len(a.Live) != 0 {
		return nil
	}
	var visible []ApplicationTarget
	for _, side := range a.Attempts {
		candidate := a
		candidate.Attempts = []ApplicationAttempt{side}
		if candidate.CheckCurrent(ctx, txm, policy) == nil {
			visible = append(visible, side.Run)
		}
	}
	return visible
}

// CheckCurrent forces the issuer and target checks to run before release even
// when returning an already buffered response needs no data access.
func (a ApplicationAccess) CheckCurrent(ctx context.Context, txm postgres.TransactionManager, policy Service) error {
	if txm == nil {
		return ErrApplicationUnavailable
	}
	ctx = postgres.ForkTransactionChecks(postgres.WithoutTransaction(ctx))
	if a.Check(ctx, policy) != nil || txm.RunRead(ctx, func(context.Context, postgres.DBTX) error { return nil }) != nil || ctx.Err() != nil {
		return ErrApplicationUnavailable
	}
	return nil
}
