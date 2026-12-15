package credentialssvc

import (
	"context"
	"strings"
	"time"

	bq "github.com/Braidplane/braidplane-core/pkg/connector/bigquery"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/googleoauth"
	"github.com/Braidplane/braidplane-core/postgres"
	repocredentials "github.com/Braidplane/braidplane-core/postgres/credentials"
)

// A full scope on a pending rotation is never evidence that the user chose to enable writes.
func canUpgradeBigQueryGrant(state repocredentials.OAuthGrantIntentState) bool {
	return state.SourceType == model.DataSourceTypeBigQuery.String() && state.ReadOnly &&
		state.Kind == CredentialKindOAuth2Grant.String() && state.Status == CredentialStatusActive.String() &&
		state.CredentialSlug != "" && state.HasGrant
}

func validateBigQueryInstallStart(params StartOAuthInstallParams, source repocredentials.OAuthGrantIntentState) error {
	if params.Intent == OAuthInstallIntentEnableBigQueryWrites {
		if !canUpgradeBigQueryGrant(source) || params.Actor.UserSlugValue() == "" || !params.IncludeWriteScopes ||
			params.ExpectedSourceRevision == nil || *params.ExpectedSourceRevision != source.SourceRevision ||
			params.ExpectedCredentialSlug != source.CredentialSlug {
			return ErrOAuthIntentConflict
		}
		return nil
	}
	if source.SourceType != params.Provider || params.IncludeWriteScopes == source.ReadOnly {
		return ErrOAuthIntentConflict
	}
	return nil
}

// Claim the attempt before leaving the database. A cancelled, failed or concurrent
// callback must never be able to retry a write upgrade with the same state.
func (s *service) claimBigQueryWriteConsent(ctx context.Context, tx postgres.DBTX, params CompleteOAuthCallbackParams, install CredentialInstall, now time.Time) (string, error) {
	if params.ValidateBigQueryWrites == nil || params.FinalizeBigQueryWrites == nil {
		return "", ErrInvalidInput.Detail("BigQuery write consent requires source verification")
	}
	current, err := s.repo.FindOAuthGrant(ctx, tx, toRepoResolveParams(ResolveRuntimeCredentialParams{Owner: install.Owner}))
	if err != nil {
		return "", err
	}
	previous := fromRepoCredentialGrant(current)
	if previous.Slug != install.ExpectedCredentialSlug || previous.Provider != install.Provider ||
		!bq.AllowsMode(previous.Scopes, true) || strings.TrimSpace(previous.Account.ID) == "" {
		return "", ErrOAuthIntentConflict
	}
	if _, err := s.repo.ConsumeOAuthInstall(ctx, tx, install.Provider, install.StateHash, now); err != nil {
		return "", err
	}
	return previous.Account.ID, nil
}

func verifyBigQueryWriteConsent(ctx context.Context, params CompleteOAuthCallbackParams, install CredentialInstall, subject string, tokens OAuthTokenSet, now time.Time) error {
	if tokens.Account.ID != subject || !googleoauth.SameScopes(install.RequestedScopes, tokens.Scopes) ||
		strings.TrimSpace(tokens.AccessToken) == "" || strings.TrimSpace(tokens.RefreshToken) == "" || !tokens.ExpiresAt.After(now) {
		return ErrOAuthIntentConflict
	}
	candidate, err := accessTokenRuntime(tokens.AccessToken, tokens.Scopes)
	if err != nil {
		return err
	}
	defer clear(candidate.PlaintextJSON)
	return params.ValidateBigQueryWrites(ctx, install, candidate)
}
