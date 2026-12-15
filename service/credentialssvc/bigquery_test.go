package credentialssvc

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	bq "github.com/Braidplane/braidplane-core/pkg/connector/bigquery"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/googleoauth"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	repocredentials "github.com/Braidplane/braidplane-core/postgres/credentials"
)

func TestBigQueryConsentIsBoundToLockedSource(t *testing.T) {
	for _, tc := range []struct {
		name           string
		change         func(*credentialRepo)
		duringExchange bool
	}{
		{"changed source", func(repo *credentialRepo) { repo.oauthGrantIntentState.SourceType = "google_workspace" }, false},
		{"mode changed before callback", func(repo *credentialRepo) { repo.oauthGrantIntentState.ReadOnly = false }, false},
		{"mode changed during exchange", func(repo *credentialRepo) { repo.oauthGrantIntentState.ReadOnly = false }, true},
		{"source revision changed during exchange", func(repo *credentialRepo) { repo.oauthGrantIntentState.SourceRevision++ }, true},
		{"credential replaced", func(repo *credentialRepo) { repo.oauthGrantIntentState.CredentialSlug = "replacement" }, true},
		{"old full install on read-only source", func(repo *credentialRepo) {
			repo.installs[0].RequestedScopes = []string{bq.FullScope, "openid", "email"}
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := newCredentialRepo()
			repo.oauthGrantIntentState.SourceType = "bigquery"
			repo.oauthGrantIntentState.ReadOnly = true
			repo.oauthGrantIntentState.CredentialSlug = "pending"
			scopes := []string{bq.ReadOnlyScope, "openid", "email"}
			provider := &fakeProviderAdapter{authURL: "https://example.test/authorize", exchange: OAuthTokenSet{
				AccessToken: "fixture", RefreshToken: "fixture-refresh", Scopes: scopes, Account: ProviderAccount{ID: "subject"},
			}}
			svc := newTestService(t, repo, ProviderRegistry{"bigquery": provider})
			params := StartOAuthInstallParams{Actor: model.UserEventActor("owner"), Owner: testOwner(), Provider: "bigquery", Intent: OAuthInstallIntentCreate, RequestedScopes: scopes, IncludeWriteScopes: true}
			_, err := svc.StartOAuthInstall(t.Context(), params)
			require.ErrorIs(t, err, ErrOAuthIntentConflict)
			require.Empty(t, repo.installs)
			params.IncludeWriteScopes = false
			install, err := svc.StartOAuthInstall(t.Context(), params)
			require.NoError(t, err)
			if tc.duringExchange {
				provider.exchangeHook = func() { tc.change(repo) }
			} else {
				tc.change(repo)
			}
			_, err = svc.CompleteOAuthCallback(t.Context(), CompleteOAuthCallbackParams{Actor: params.Actor, Provider: "bigquery", State: install.State, Code: "fixture-code"})
			require.ErrorIs(t, err, ErrOAuthIntentConflict)
			require.Equal(t, tc.duringExchange, provider.exchangeCalls == 1)
			require.Empty(t, repo.grants)
		})
	}
}

func TestBigQueryWriteConsentOnlyStartsForReviewedActiveOAuth(t *testing.T) {
	for _, scenario := range []string{"eligible", "no user", "non Google", "already writable", "credential changed", "revision changed", "pending", "revoked", "static", "no grant", "wrong scope", "no writes"} {
		t.Run(scenario, func(t *testing.T) {
			repo := newCredentialRepo()
			repo.oauthGrantIntentState = repocredentials.OAuthGrantIntentState{
				SourceType: "bigquery", ReadOnly: true, SourceRevision: 3, CredentialSlug: "original",
				Kind: CredentialKindOAuth2Grant.String(), Status: CredentialStatusActive.String(), HasGrant: true,
			}
			provider := &fakeProviderAdapter{authURL: "https://example.test/authorize"}
			svc := newTestService(t, repo, ProviderRegistry{"bigquery": provider, "hubspot": provider})
			params := StartOAuthInstallParams{
				Owner: testOwner(), Provider: "bigquery", Intent: OAuthInstallIntentEnableBigQueryWrites,
				RequestedScopes: []string{"openid", "email", bq.FullScope}, IncludeWriteScopes: true, Actor: model.UserEventActor("owner"),
				ExpectedSourceRevision: new(int64(3)), ExpectedCredentialSlug: "original",
			}
			switch scenario {
			case "no user":
				params.Actor = model.APIKeyEventActor("key")
			case "non Google":
				params.Provider = "hubspot"
			case "already writable":
				repo.oauthGrantIntentState.ReadOnly = false
			case "credential changed":
				repo.oauthGrantIntentState.CredentialSlug = "other"
			case "revision changed":
				repo.oauthGrantIntentState.SourceRevision++
			case "pending":
				repo.oauthGrantIntentState.Status = CredentialStatusPending.String()
			case "revoked":
				repo.oauthGrantIntentState.Status = CredentialStatusRevoked.String()
			case "static":
				repo.oauthGrantIntentState.Kind = CredentialKindStaticSecret.String()
			case "no grant":
				repo.oauthGrantIntentState.HasGrant = false
			case "wrong scope":
				params.RequestedScopes[2] = bq.ReadOnlyScope
			case "no writes":
				params.IncludeWriteScopes = false
			}
			install, err := svc.StartOAuthInstall(t.Context(), params)
			if scenario == "eligible" {
				require.NoError(t, err)
				require.Len(t, repo.installs, 1)
				require.Equal(t, OAuthInstallIntentEnableBigQueryWrites, install.Intent)
				return
			}
			require.Error(t, err)
			require.Empty(t, repo.installs)
		})
	}
}

func TestBigQueryWriteConsentRechecksExpiryAndGrantAfterProbe(t *testing.T) {
	for _, scenario := range []string{"member departed", "expired attempt", "expired token", "cancelled", "revoked during probe", "changed grant", "missing finalizer", "missing probe"} {
		t.Run(scenario, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			now := time.Date(2026, 6, 3, 10, 0, 0, 0, time.UTC)
			repo := newCredentialRepo()
			repo.oauthGrantIntentState = repocredentials.OAuthGrantIntentState{
				SourceType: "bigquery", ReadOnly: true, SourceRevision: 3, CredentialSlug: "original",
				Kind: CredentialKindOAuth2Grant.String(), Status: CredentialStatusActive.String(), HasGrant: true,
			}
			repo.grant = repocredentials.CredentialGrant{
				Slug: "original", Provider: "bigquery", Account: []byte(`{"ID":"subject"}`), Scopes: []string{"openid", "email", bq.ReadOnlyScope},
				Status: CredentialStatusActive.String(), Kind: CredentialKindOAuth2Grant.String(),
			}
			scopes := []string{"openid", "email", bq.FullScope}
			provider := &fakeProviderAdapter{authURL: "https://example.test/authorize", exchange: OAuthTokenSet{
				AccessToken: "fixture-write", RefreshToken: "fixture-refresh", Scopes: scopes, Account: ProviderAccount{ID: "subject"}, ExpiresAt: now.Add(time.Minute),
			}}
			svc, err := newUnitCredentialService(testutil.FakeTransactionManager{}, repo, testutil.NewFakeEncryptor(), ProviderRegistry{"bigquery": provider}, testutil.FakeClock{NowFn: func() time.Time { return now }}, false)
			require.NoError(t, err)
			user := model.UserEventActor("owner")
			install, err := svc.StartOAuthInstall(ctx, StartOAuthInstallParams{
				Owner: testOwner(), Provider: "bigquery", Intent: OAuthInstallIntentEnableBigQueryWrites, RequestedScopes: scopes,
				IncludeWriteScopes: true, Actor: user, ExpectedSourceRevision: new(int64(3)), ExpectedCredentialSlug: "original",
			})
			require.NoError(t, err)
			if scenario == "member departed" {
				provider.exchangeHook = func() { repo.installs = nil }
			}
			probed := false
			params := CompleteOAuthCallbackParams{
				Provider: "bigquery", State: install.State, Code: "fixture-code", Actor: user,
				ValidateBigQueryWrites: func(_ context.Context, _ CredentialInstall, _ RuntimeCredential) error {
					probed = true
					switch scenario {
					case "expired attempt":
						now = install.ExpiresAt.Add(time.Second)
					case "expired token":
						now = provider.exchange.ExpiresAt
					case "cancelled":
						cancel()
					case "revoked during probe":
						repo.oauthGrantIntentState.Status = CredentialStatusRevoked.String()
					case "changed grant":
						repo.oauthGrantIntentState.CredentialSlug = "replacement"
					}
					return nil
				},
				FinalizeBigQueryWrites: func(context.Context, CredentialInstall) error {
					t.Fatal("failed consent may not enable writes")
					return nil
				},
			}
			if scenario == "missing probe" {
				params.ValidateBigQueryWrites = nil
			}
			if scenario == "missing finalizer" {
				params.FinalizeBigQueryWrites = nil
			}
			_, err = svc.CompleteOAuthCallback(ctx, params)
			require.Error(t, err)
			switch scenario {
			case "member departed":
				require.ErrorIs(t, err, ErrOAuthStateInvalid)
			case "expired attempt":
				require.ErrorIs(t, err, ErrOAuthStateExpired)
			case "cancelled":
				require.ErrorIs(t, err, context.Canceled)
			case "missing probe", "missing finalizer":
				require.Zero(t, provider.exchangeCalls)
			default:
				require.ErrorIs(t, err, ErrOAuthIntentConflict)
			}
			require.Equal(t, scenario != "member departed" && params.ValidateBigQueryWrites != nil && params.FinalizeBigQueryWrites != nil, probed)
			require.Empty(t, repo.grants)
		})
	}
}

func TestBigQueryAutomaticRefreshPreservesAccountAndPermission(t *testing.T) {
	for _, tc := range []struct {
		name, scope, subject string
		refreshError         error
	}{
		{"email alias", bq.ReadOnlyScope, "subject", nil},
		{"broader", bq.FullScope, "subject", nil},
		{"different account", bq.ReadOnlyScope, "other", nil},
		{"scope mismatch response", bq.ReadOnlyScope, "subject", googleoauth.ErrScopeMismatch},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Date(2026, 6, 3, 10, 0, 0, 0, time.UTC)
			repo := newCredentialRepo()
			repo.oauthGrantIntentState.SourceType = "bigquery"
			repo.oauthGrantIntentState.ReadOnly = true
			repo.oauthGrantIntentState.CredentialSlug = "pending"
			scopes := []string{bq.ReadOnlyScope, "openid", "email"}
			provider := &fakeProviderAdapter{
				authURL:    "https://example.test/authorize",
				exchange:   OAuthTokenSet{AccessToken: "fixture", RefreshToken: "fixture-refresh", Scopes: scopes, Account: ProviderAccount{ID: "subject"}, ExpiresAt: now.Add(time.Hour)},
				refresh:    OAuthTokenSet{AccessToken: "refreshed", Scopes: []string{"openid", "https://www.googleapis.com/auth/userinfo.email", tc.scope}, Account: ProviderAccount{ID: tc.subject}, ExpiresAt: now.Add(3 * time.Hour)},
				refreshErr: tc.refreshError,
			}
			registry := ProviderRegistry{"bigquery": provider}
			svc := newTestServiceAt(t, repo, registry, now)
			install, err := svc.StartOAuthInstall(t.Context(), StartOAuthInstallParams{Actor: model.UserEventActor("owner"), Owner: testOwner(), Provider: "bigquery", Intent: OAuthInstallIntentCreate, RequestedScopes: scopes})
			require.NoError(t, err)
			_, err = svc.CompleteOAuthCallback(t.Context(), CompleteOAuthCallbackParams{Actor: model.UserEventActor("owner"), Provider: "bigquery", State: install.State, Code: "fixture-code"})
			require.NoError(t, err)
			require.Len(t, repo.grants, 1)
			svc = newTestServiceAt(t, repo, registry, now.Add(2*time.Hour))
			got, err := svc.ResolveRuntimeCredential(t.Context(), ResolveRuntimeCredentialParams{Owner: testOwner()})
			require.Equal(t, scopes, provider.refreshParams.Scopes)
			if tc.scope == bq.ReadOnlyScope && tc.subject == "subject" && tc.refreshError == nil {
				require.NoError(t, err)
				require.Len(t, repo.grants, 2)
				require.Equal(t, provider.refresh.Scopes, repo.grant.Scopes)
				require.Contains(t, string(got.PlaintextJSON), bq.ReadOnlyScope)
			} else {
				require.ErrorIs(t, err, ErrGoogleGrantReconnectRequired)
				require.Empty(t, got.PlaintextJSON)
				require.Len(t, repo.grants, 1)
				require.Equal(t, scopes, repo.grant.Scopes)
			}
		})
	}
}
