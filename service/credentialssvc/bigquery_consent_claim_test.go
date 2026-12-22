package credentialssvc

import (
	"context"
	"testing"

	bq "github.com/Braidplane/braidplane-core/pkg/connector/bigquery"
	repocredentials "github.com/Braidplane/braidplane-core/postgres/credentials"
	"github.com/stretchr/testify/require"
)

func TestBigQueryConsentClaimRequiresOriginalGrantAndUnusedState(t *testing.T) {
	for _, tc := range []struct {
		name                        string
		missing, replaced, consumed bool
		want                        error
	}{
		{"grant removed", true, false, false, ErrCredentialNotFound},
		{"credential replaced", false, true, false, ErrOAuthIntentConflict},
		{"concurrent callback", false, false, true, ErrOAuthStateConsumed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := newCredentialRepo()
			svc := newTestService(t, repo, nil).(*service)
			now := svc.now()
			install := CredentialInstall{Owner: testOwner(), Provider: "bigquery", ExpectedCredentialSlug: "original", StateHash: "synthetic-state"}
			repo.installs = []repocredentials.CredentialInstall{{Provider: install.Provider, StateHash: install.StateHash, ExpiresAt: now}}
			if !tc.missing {
				repo.grant = repocredentials.CredentialGrant{
					Slug: "original", Provider: install.Provider, Account: []byte(`{"ID":"subject"}`),
					Scopes: []string{"openid", "email", bq.ReadOnlyScope}, Status: "active", Kind: "oauth2_grant",
				}
			}
			if tc.replaced {
				repo.grant.Slug = "replacement"
			}
			if tc.consumed {
				repo.installs[0].ConsumedAt = &now
			}
			params := CompleteOAuthCallbackParams{
				ValidateBigQueryWrites: func(context.Context, CredentialInstall, RuntimeCredential) error { return nil },
				FinalizeBigQueryWrites: func(context.Context, CredentialInstall) error { return nil },
			}
			subject, err := svc.claimBigQueryWriteConsent(t.Context(), nil, params, install, now)
			require.ErrorIs(t, err, tc.want)
			require.Empty(t, subject)
			require.Equal(t, tc.consumed, repo.installs[0].ConsumedAt != nil)
		})
	}
}
