package credentialssvc

import (
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/stripeoauth"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/stretchr/testify/require"
)

type guardedRenewalAdapter struct{ fakeProviderAdapter }

func (*guardedRenewalAdapter) SupportsGuardedRefresh() bool                  { return true }
func (*guardedRenewalAdapter) SupportsGuardedStripeRefresh(mode string) bool { return mode == "test" }

func TestDelegatedRenewalRequiresMatchingOwnerAndActiveGrant(t *testing.T) {
	owner := testOwner()
	rev := int64(4)
	for _, tc := range []struct {
		name     string
		owner    CredentialOwner
		revision *int64
		status   CredentialStatus
		want     error
	}{
		{"other owner", testEnvironmentSecretOwner(), &rev, CredentialStatusActive, authorization.ErrQueuedDelegationDenied},
		{"missing revision", owner, nil, CredentialStatusActive, authorization.ErrQueuedDelegationDenied},
		{"revoked", owner, &rev, CredentialStatusRevoked, ErrProviderGrantRevoked},
		{"pending", owner, &rev, CredentialStatusPending, ErrCredentialNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := newTestService(t, newCredentialRepo(), nil).(*service)
			got, err := svc.refreshDelegatedGrant(t.Context(), CredentialGrant{Owner: owner, Status: tc.status}, RefreshGrantParams{Owner: tc.owner, ExpectedSourceRevision: tc.revision})
			require.ErrorIs(t, err, tc.want)
			require.Zero(t, got)
		})
	}
}

func TestDelegatedRenewalRejectsUnverifiedProviderBindings(t *testing.T) {
	org := CredentialOwner{Kind: CredentialOwnerKindOrganizationGitLab, OrgSlug: "acme"}
	source := testOwner()
	for _, tc := range []struct {
		name, provider string
		owner          CredentialOwner
		guarded        bool
		want           error
	}{
		{"organization GitLab missing instance", "gitlab", org, false, ErrGitLabRepositoryGrantUnverified},
		{"source GitLab missing instance", "gitlab", source, false, ErrInvalidInput},
		{"HubSpot adapter unavailable", "hubspot", source, false, authorization.ErrQueuedDelegationDenied},
		{"HubSpot missing issuer", "hubspot", source, true, ErrHubSpotGrantReconnectRequired},
		{"Google adapter unavailable", "bigquery", source, false, authorization.ErrQueuedDelegationDenied},
		{"Google account mismatch", "bigquery", source, true, ErrGoogleGrantReconnectRequired},
		{"HTTP organization owner", "http", org, false, authorization.ErrQueuedDelegationDenied},
		{"HTTP missing app", "http", source, false, ErrHTTPGrantReconnectRequired},
		{"Stripe adapter unavailable", "stripe_test", source, false, authorization.ErrQueuedDelegationDenied},
		{"Stripe account mismatch", "stripe_test", source, true, ErrStripeGrantReconnectRequired},
		{"unsupported provider", "slack", source, false, authorization.ErrQueuedDelegationDenied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			providers := ProviderRegistry{}
			if tc.guarded {
				providers[tc.provider] = &guardedRenewalAdapter{}
			}
			svc := newTestService(t, newCredentialRepo(), providers).(*service)
			tokens := OAuthTokenSet{AccessToken: "expired", RefreshToken: "synthetic", ExpiresAt: svc.now().Add(-time.Hour), Account: ProviderAccount{ID: "12345"}, Scopes: []string{"read"}}
			if tc.provider == "stripe_test" {
				tokens.Account.ID = "acct_original"
				tokens.Scopes = []string{stripeoauth.Scope}
			}
			grant, err := svc.grantFromTokenSet(tc.owner, tc.provider, tokens, svc.now(), "stored")
			require.NoError(t, err)
			if tc.guarded {
				switch tc.provider {
				case "bigquery":
					grant.Account.ID = "67890"
				case "stripe_test":
					grant.Account.ID = "acct_changed"
				}
			}
			rev := int64(4)
			got, err := svc.refreshDelegatedGrant(t.Context(), grant, RefreshGrantParams{Owner: tc.owner, ExpectedSourceRevision: &rev})
			require.True(t, xerror.Is(err, tc.want), "got %v, want %v", err, tc.want)
			require.Zero(t, got)
		})
	}
}

func TestIncompleteRuntimeGrantReturnsNoCredential(t *testing.T) {
	for _, tc := range []struct {
		provider string
		want     error
	}{{"slack", ErrCredentialNotFound}, {"http", ErrProviderNotConfigured}} {
		t.Run(tc.provider, func(t *testing.T) {
			got, err := grantRuntimeCredential(CredentialGrant{Provider: tc.provider}, OAuthTokenSet{AccessToken: "synthetic"})
			require.ErrorIs(t, err, tc.want)
			require.Zero(t, got)
		})
	}
}
