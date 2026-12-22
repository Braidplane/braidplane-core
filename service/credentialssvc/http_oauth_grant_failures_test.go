package credentialssvc

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	repocredentials "github.com/Braidplane/braidplane-core/postgres/credentials"
	"github.com/stretchr/testify/require"
)

type machineGrantStore struct {
	*credentialRepo
	writes            int
	locks             int
	lockErr, writeErr error
	changed           bool
}

func (r *machineGrantStore) LockOAuthGrantIntent(ctx context.Context, db postgres.DBTX, p repocredentials.ResolveRuntimeCredentialParams) (repocredentials.OAuthGrantIntentState, error) {
	r.locks++
	state, err := r.credentialRepo.LockOAuthGrantIntent(ctx, db, p)
	if r.locks == 2 {
		if r.changed {
			state.SourceRevision++
		}
		return state, r.lockErr
	}
	return state, err
}

func (r *machineGrantStore) CreateOAuthGrant(context.Context, postgres.DBTX, repocredentials.CredentialGrant, string) (repocredentials.CredentialGrant, error) {
	r.writes++
	return repocredentials.CredentialGrant{}, r.writeErr
}

func TestMachineGrantRejectsFailedFinalization(t *testing.T) {
	for _, tc := range []struct {
		name              string
		lockErr, writeErr error
		changed           bool
		want              error
	}{
		{"source revision changed", nil, nil, true, ErrOAuthIntentConflict},
		{"source vanished", ErrCredentialNotFound, nil, false, ErrCredentialNotFound},
		{"concurrent grant", nil, ErrOAuthGrantConflict, false, ErrOAuthGrantConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc, repo, app := newHTTPTestService(t, func(w http.ResponseWriter, _ *http.Request) {
				_, _ = fmt.Fprint(w, `{"access_token":"synthetic","token_type":"Bearer","expires_in":60}`)
			}, "client_credentials")
			store := &machineGrantStore{credentialRepo: repo, lockErr: tc.lockErr, writeErr: tc.writeErr, changed: tc.changed}
			svc.repo = store
			require.NoError(t, svc.ConfigureHTTPOAuthApp(t.Context(), ConfigureHTTPOAuthAppParams{Owner: testOwner(), App: app}))
			got, err := svc.ConnectHTTPOAuthClientCredentials(t.Context(), ResolveRuntimeCredentialParams{Owner: testOwner()})
			require.ErrorIs(t, err, tc.want)
			require.Zero(t, got)
			require.Equal(t, 2, store.locks)
			if tc.writeErr != nil {
				require.Equal(t, 1, store.writes)
			} else {
				require.Zero(t, store.writes)
			}
		})
	}
}

func TestMachineGrantProviderFailuresStayPrivate(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		want   error
	}{
		{"rejected", 400, ErrProviderInvalidGrant}, {"unavailable", 503, ErrProviderUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc, repo, app := newHTTPTestService(t, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = fmt.Fprint(w, `{"error":"invalid_grant","error_description":"private-diagnostic"}`)
			}, "client_credentials")
			require.NoError(t, svc.ConfigureHTTPOAuthApp(t.Context(), ConfigureHTTPOAuthAppParams{Owner: testOwner(), App: app}))
			got, err := svc.ConnectHTTPOAuthClientCredentials(t.Context(), ResolveRuntimeCredentialParams{Owner: testOwner()})
			require.ErrorIs(t, err, tc.want)
			require.NotContains(t, err.Error(), "private-diagnostic")
			require.Zero(t, got)
			require.Empty(t, repo.grant.EncryptedTokenSet)
			draft, err := svc.AcquireHTTPOAuthTestCredential(t.Context(), app)
			require.ErrorIs(t, err, tc.want)
			require.Empty(t, draft.PlaintextJSON)
		})
	}
}

func TestMachineGrantRequiresValidAppAndSource(t *testing.T) {
	svc, repo, app := newHTTPTestService(t, func(http.ResponseWriter, *http.Request) { t.Error("unexpected exchange") }, "authorization_code")
	ctx := t.Context()
	owner := testOwner()
	p := ResolveRuntimeCredentialParams{Owner: owner}
	_, err := svc.ConnectHTTPOAuthClientCredentials(ctx, ResolveRuntimeCredentialParams{Owner: testEnvironmentSecretOwner()})
	require.True(t, xerror.Is(err, ErrInvalidInput))
	_, err = svc.ConnectHTTPOAuth(ctx, StartOAuthInstallParams{Owner: testEnvironmentSecretOwner()})
	require.True(t, xerror.Is(err, ErrInvalidInput))
	repo.oauthGrantIntentErr = ErrOAuthIntentConflict
	_, err = svc.ConnectHTTPOAuthClientCredentials(ctx, p)
	require.ErrorIs(t, err, ErrOAuthIntentConflict)
	repo.oauthGrantIntentErr = nil
	_, err = svc.ConnectHTTPOAuthClientCredentials(ctx, p)
	require.ErrorIs(t, err, ErrCredentialNotFound)
	require.NoError(t, svc.ConfigureHTTPOAuthApp(ctx, ConfigureHTTPOAuthAppParams{Owner: owner, App: app}))
	_, err = svc.ConnectHTTPOAuthClientCredentials(ctx, p)
	require.True(t, xerror.Is(err, ErrInvalidInput))
	encrypted, err := svc.encryptPayload(credentialScope(owner.OrgSlug, owner.DataSourceSlug, "http-oauth-app"), []byte("{"))
	require.NoError(t, err)
	repo.httpApps[toRepoResolveParams(p)] = encrypted
	_, err = svc.ConnectHTTPOAuthClientCredentials(ctx, p)
	require.True(t, xerror.Is(err, ErrInvalidInput))
	draft, err := svc.AcquireHTTPOAuthTestCredential(ctx, HTTPOAuthApp{})
	require.True(t, xerror.Is(err, ErrInvalidInput))
	require.Zero(t, draft)
	require.Empty(t, repo.grant.EncryptedTokenSet)
}

func TestMachineGrantPreservesDispatchDenialOnlyForVerifiedRefresh(t *testing.T) {
	svc, _, app := newHTTPTestService(t, func(http.ResponseWriter, *http.Request) { t.Error("unexpected exchange") }, "client_credentials")
	ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return ErrRuntimeCredentialChanged })
	draft, err := svc.AcquireHTTPOAuthTestCredential(ctx, app)
	require.ErrorIs(t, err, ErrProviderUnavailable)
	require.NotErrorIs(t, err, ErrRuntimeCredentialChanged)
	require.Zero(t, draft)

	provider, err := svc.newHTTPOAuthProvider(app)
	require.NoError(t, err)
	verified := context.WithValue(ctx, verifiedHTTPRefreshKey{}, struct{}{})
	tokens, err := provider.Refresh(verified, RefreshParams{Scopes: app.Config.Scopes})
	require.ErrorIs(t, err, ErrRuntimeCredentialChanged)
	require.Empty(t, tokens.AccessToken)
	require.Empty(t, tokens.RefreshToken)
}

type refreshClaimStore struct {
	*credentialRepo
	claimErr error
	cancel   context.CancelFunc
}

func (r *refreshClaimStore) ClaimHTTPOAuthRefresh(ctx context.Context, db postgres.DBTX, g repocredentials.CredentialGrant, id string) (bool, error) {
	if r.claimErr != nil {
		return false, r.claimErr
	}
	if r.cancel != nil {
		r.cancel()
	}
	return r.credentialRepo.ClaimHTTPOAuthRefresh(ctx, db, g, id)
}

func TestRotatingGrantClaimStopsBeforeExchange(t *testing.T) {
	for _, tc := range []struct {
		name                  string
		busy, missing, cancel bool
		claimErr, want        error
	}{
		{"claim failed", false, false, false, ErrCredentialNotFound, ErrCredentialNotFound},
		{"removed while held", false, true, false, nil, ErrCredentialNotFound},
		{"removed while waiting", true, true, false, nil, ErrCredentialNotFound},
		{"revoked while held", false, false, false, nil, ErrOAuthGrantConflict},
		{"cancelled while waiting", true, false, true, nil, ErrProviderUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &refreshClaimStore{credentialRepo: newCredentialRepo(), claimErr: tc.claimErr}
			svc := newTestService(t, repo, nil).(*service)
			g := CredentialGrant{Owner: testOwner(), Slug: "machine", Provider: "http", Status: CredentialStatusActive, Kind: CredentialKindOAuth2Grant}
			repo.httpRefreshClaimed = tc.busy
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if !tc.missing {
				repo.grant = toRepoCredentialGrant(g)
			}
			if tc.cancel {
				repo.cancel = cancel
			} else if !tc.missing {
				repo.grant.Status = "revoked"
			}
			got, err := svc.refreshGrant(ctx, g, svc.now(), model.SystemEventActor())
			require.ErrorIs(t, err, tc.want)
			require.Zero(t, got)
			require.Equal(t, tc.busy, repo.httpRefreshClaimed)
		})
	}
}
