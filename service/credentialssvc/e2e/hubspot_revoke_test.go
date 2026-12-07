package e2e

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/postgres"
	repocredentials "github.com/Braidplane/braidplane-core/postgres/credentials"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/credentialssvc/provider/hubspot"
)

func TestHubSpotRevokePersistsProviderConfirmation(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}

	pool := e2edb.OpenIsolatedPostgresPool(t, "HubSpot revoke service integration test")
	for _, tc := range []struct {
		name           string
		providerStatus int
		wantError      error
		refuseDispatch bool
	}{
		{name: "confirmed", providerStatus: http.StatusNoContent},
		{name: "unconfirmed", providerStatus: http.StatusServiceUnavailable, wantError: credentialssvc.ErrProviderRevokeUnconfirmed},
		{name: "authority lost before provider dispatch", wantError: credentialssvc.ErrProviderRevokeUnconfirmed, refuseDispatch: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var revokeCalls atomic.Int32
			provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/oauth/2026-03/token":
					w.Header().Set("Content-Type", "application/json")
					_, _ = fmt.Fprint(w, `{"access_token":"synthetic-access","refresh_token":"synthetic-refresh","expires_in":1800,"scopes":["oauth","crm.objects.contacts.read"],"hub_id":123}`)
				case "/oauth/2026-03/token/revoke":
					revokeCalls.Add(1)
					w.WriteHeader(tc.providerStatus)
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			t.Cleanup(provider.Close)
			adapter, err := hubspot.New(hubspot.Config{
				ClientID: "synthetic-client", ClientSecret: "synthetic-secret",
				RedirectURI: provider.URL + "/provider-connectors/hubspot/callback",
				BaseURL:     provider.URL, AllowPlaintext: true,
			})
			require.NoError(t, err)
			key := []byte("0123456789abcdef0123456789abcdef")
			encryptor, err := crypto.NewCredentialKeyring("initial", map[string][]byte{"initial": key}, key)
			require.NoError(t, err)
			svc, err := credentialssvc.New(postgres.NewTransactionManager(pool), repocredentials.New(),
				encryptor, credentialssvc.ProviderRegistry{"hubspot": adapter},
				testutil.FakeClock{NowFn: time.Now}, false)
			require.NoError(t, err)

			org := uniqueCredentialE2ESlug("hubspot-revoke-org")
			source := uniqueCredentialE2ESlug("hubspot-revoke-source")
			seedCredentialLifecycleDataSource(t, pool, org, source)
			owner := credentialOwner(org, source)
			install, err := svc.StartOAuthInstall(t.Context(), credentialssvc.StartOAuthInstallParams{
				Owner: owner, Provider: "hubspot", Intent: credentialssvc.OAuthInstallIntentRotate,
			})
			require.NoError(t, err)
			completed, err := svc.CompleteOAuthCallback(t.Context(), credentialssvc.CompleteOAuthCallbackParams{
				Provider: "hubspot", State: install.State, Code: "synthetic-code",
			})
			require.NoError(t, err)
			stale := completed.Credential
			stale.UpdatedAt = stale.UpdatedAt.Add(-time.Second)
			staleTag := stale.GrantETag(owner)
			_, err = svc.Revoke(t.Context(), credentialssvc.RevokeParams{Owner: owner, ExpectedETag: &staleTag})
			require.ErrorIs(t, err, credentialssvc.ErrOAuthGrantConflict)
			require.Zero(t, revokeCalls.Load())
			require.Positive(t, storedGrantTokenPayloadLen(t, pool, org, source))

			tag := completed.Credential.GrantETag(owner)
			ctx := t.Context()
			var checks atomic.Int32
			if tc.refuseDispatch {
				ctx = postgres.WithTransactionChecks(ctx)
				postgres.AddTransactionCheck(ctx, func(context.Context, postgres.DBTX) error {
					// The initial read, local revocation, and preflight pass before the provider transport rechecks.
					if checks.Add(1) >= 4 {
						return credentialssvc.ErrOAuthIntentConflict
					}
					return nil
				})
			}
			first, err := svc.Revoke(ctx, credentialssvc.RevokeParams{Owner: owner, ExpectedETag: &tag})
			require.ErrorIs(t, err, tc.wantError)
			require.Equal(t, credentialssvc.CredentialStatusRevoked, first.Status)
			require.Zero(t, storedGrantTokenPayloadLen(t, pool, org, source))
			active, _ := storedDataSourceHealth(t, pool, org, source)
			require.False(t, active)

			_, err = svc.Revoke(t.Context(), credentialssvc.RevokeParams{Owner: owner, ExpectedETag: &tag})
			require.ErrorIs(t, err, credentialssvc.ErrOAuthGrantConflict)
			again, err := svc.Revoke(t.Context(), credentialssvc.RevokeParams{Owner: owner})
			require.ErrorIs(t, err, tc.wantError)
			require.Equal(t, first.OAuth.FailureCode, again.OAuth.FailureCode)
			if tc.refuseDispatch {
				require.EqualValues(t, 4, checks.Load())
				require.Zero(t, revokeCalls.Load())
			} else {
				require.EqualValues(t, 1, revokeCalls.Load())
			}
		})
	}
}
