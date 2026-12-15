package e2e

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	workspace "github.com/Braidplane/braidplane-core/pkg/connector/googleworkspace"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	repocredentials "github.com/Braidplane/braidplane-core/postgres/credentials"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	workspaceoauth "github.com/Braidplane/braidplane-core/service/credentialssvc/provider/googleworkspace"
	"github.com/stretchr/testify/require"
)

func TestWorkspaceOAuthRenewalUsesPinnedGrantAndRechecksDispatch(t *testing.T) {
	if testing.Short() {
		t.Skip("requires PostgreSQL")
	}
	const provider = "google_workspace"
	const tokenURL = "https://oauth2.googleapis.com/token"
	const identityURL = "https://openidconnect.googleapis.com/v1/userinfo"
	const scopes = "openid email " + workspace.FileScope
	revoked := xerror.New(xerror.KindForbidden, "SYNTHETIC_GUARD_DENIED", "Synthetic authority revoked")
	for _, tc := range []struct {
		name         string
		denyAt       int
		staleVersion bool
		brokenToken  bool
		tokenScopes  string
		renewedSub   string
		wantPaths    []string
		wantErr      error
	}{
		{name: "allowed", wantPaths: []string{tokenURL, identityURL}},
		{name: "stale_version", staleVersion: true, wantErr: credentialssvc.ErrRuntimeCredentialChanged},
		{name: "revoked_before_exchange", denyAt: 3, wantErr: revoked},
		{name: "revoked_before_identity", denyAt: 4, wantPaths: []string{tokenURL}, wantErr: revoked},
		{name: "truncated_exchange", brokenToken: true, wantPaths: []string{tokenURL}, wantErr: credentialssvc.ErrProviderUnavailable},
		{name: "reduced_scopes", tokenScopes: "openid email", wantPaths: []string{tokenURL}, wantErr: credentialssvc.ErrProviderUnavailable},
		{name: "different_subject", renewedSub: "other-account", wantPaths: []string{tokenURL, identityURL}, wantErr: credentialssvc.ErrOAuthIntentConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			pool := e2edb.OpenPostgresPool(t, "Workspace OAuth renewal")
			org, source := uniqueCredentialE2ESlug("workspace-renew-org"), uniqueCredentialE2ESlug("workspace-renew-source")
			seedCredentialLifecycleDataSource(t, pool, org, source)
			_, err := pool.Exec(ctx, `UPDATE data_sources SET type = 'google_workspace', config = '{"access_mode":"selected_files"}'
WHERE organization_id = (SELECT id FROM organizations WHERE slug = $1) AND slug = $2`, org, source)
			require.NoError(t, err)
			cipher, err := crypto.NewCredentialKeyring("initial", map[string][]byte{"initial": []byte("0123456789abcdef0123456789abcdef")}, []byte("0123456789abcdef0123456789abcdef"))
			require.NoError(t, err)
			adapter, err := workspaceoauth.New(workspaceoauth.Config{ClientID: "fixture-client", ClientSecret: "fixture-secret", RedirectURI: "https://app.test/callback"})
			require.NoError(t, err)
			repo := repocredentials.New()
			svc, err := credentialssvc.New(postgres.NewTransactionManager(pool), repo, cipher,
				credentialssvc.ProviderRegistry{provider: adapter}, testutil.FakeClock{NowFn: time.Now}, false)
			require.NoError(t, err)

			var paths []string
			oldTransport := http.DefaultTransport
			http.DefaultTransport = workspaceOAuthRoundTripper(func(req *http.Request) (*http.Response, error) {
				paths = append(paths, req.URL.String())
				var response io.Reader
				switch req.URL.String() {
				case tokenURL:
					require.Equal(t, http.MethodPost, req.Method)
					require.NoError(t, req.ParseForm())
					require.NoError(t, req.Body.Close())
					require.Equal(t, "fixture-client", req.Form.Get("client_id"))
					if req.Form.Get("grant_type") == "authorization_code" {
						response = strings.NewReader(`{"access_token":"initial-access","refresh_token":"initial-refresh","expires_in":3600,"token_type":"Bearer","scope":"` + scopes + `"}`)
						break
					}
					require.Equal(t, "refresh_token", req.Form.Get("grant_type"))
					require.Equal(t, "initial-refresh", req.Form.Get("refresh_token"))
					response = strings.NewReader(`{"access_token":"renewed-access","refresh_token":"renewed-refresh","expires_in":3600,"token_type":"Bearer","scope":"` + tc.tokenScopes + `"}`)
					if tc.brokenToken {
						response = io.MultiReader(response, iotest.ErrReader(io.ErrUnexpectedEOF))
					}
				case identityURL:
					require.Equal(t, http.MethodGet, req.Method)
					subject := "saved-account"
					if req.Header.Get("Authorization") != "Bearer initial-access" {
						require.Equal(t, "Bearer renewed-access", req.Header.Get("Authorization"))
						if tc.renewedSub != "" {
							subject = tc.renewedSub
						}
					}
					response = strings.NewReader(`{"sub":"` + subject + `","email":"fixture@example.test","email_verified":true}`)
				default:
					t.Fatalf("unexpected provider URL: %s", req.URL)
				}
				return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(response)}, nil
			})
			defer func() { http.DefaultTransport = oldTransport }()

			owner := credentialOwner(org, source)
			actor := datasourcee2e.SeedConsentMember(t, pool, org)
			install, err := svc.StartOAuthInstall(ctx, credentialssvc.StartOAuthInstallParams{
				Actor: actor,
				Owner: owner, Provider: provider, Intent: credentialssvc.OAuthInstallIntentRotate, AccessMode: workspace.SelectedFiles,
			})
			require.NoError(t, err)
			install = datasourcee2e.AcceptWorkspaceReview(ctx, t, pool, svc, owner, actor, install)
			consent := func(context.Context, credentialssvc.CredentialInstall, credentialssvc.OAuthTokenSet) error {
				return nil
			}
			completed, err := svc.CompleteOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{
				Actor:    actor,
				Provider: provider, State: install.State, Code: "fixture-code", ValidateWorkspace: consent, FinalizeWorkspace: consent,
			})
			require.NoError(t, err)
			require.Equal(t, []string{tokenURL, identityURL}, paths)
			paths = nil
			_, err = pool.Exec(ctx, `UPDATE credential_oauth_grants g SET access_token_expires_at = NOW() - INTERVAL '1 minute'
FROM data_sources ds JOIN organizations o ON o.id = ds.organization_id WHERE g.credential_id = ds.credential_id AND o.slug = $1 AND ds.slug = $2`, org, source)
			require.NoError(t, err)

			storedVersion := credentialssvc.RuntimeCredentialVersion(completed.Credential.Slug, completed.Credential.UpdatedAt)
			params := credentialssvc.ResolveRuntimeCredentialParams{Owner: owner, ExpectedVersion: storedVersion}
			if tc.staleVersion {
				params.ExpectedVersion = "stale-version"
			}
			checks := 0
			guarded := providercall.WithCheck(ctx, func(context.Context) error {
				checks++
				if tc.denyAt > 0 && checks >= tc.denyAt {
					return revoked
				}
				return nil
			})
			runtime, err := svc.ResolveRuntimeCredential(guarded, params)
			require.Equal(t, tc.wantPaths, paths)
			repoOwner := repocredentials.ResolveRuntimeCredentialParams{OwnerKind: repocredentials.OwnerKindDataSource, OrgSlug: org, DataSourceSlug: source}
			stored, readErr := repo.FindOAuthGrant(ctx, pool, repoOwner)
			require.NoError(t, readErr)
			actualVersion := credentialssvc.RuntimeCredentialVersion(stored.Slug, stored.UpdatedAt)
			if tc.wantErr == nil {
				require.NoError(t, err)
				require.Contains(t, string(runtime.PlaintextJSON), "renewed-access")
				require.NotContains(t, string(runtime.PlaintextJSON), "renewed-refresh")
				require.NotEqual(t, storedVersion, runtime.Version)
				require.Equal(t, runtime.Version, actualVersion)
			} else {
				require.ErrorIs(t, err, tc.wantErr)
				require.Empty(t, runtime.PlaintextJSON)
				require.Equal(t, storedVersion, actualVersion)
				if tc.denyAt > 0 {
					var denied providercall.DispatchDeniedError
					require.ErrorAs(t, err, &denied)
				}
			}
			// Check real claim cleanup and fencing on the named source grant.
			claimed, err := repo.ClaimHTTPOAuthRefresh(ctx, pool, stored, "claim-holder")
			require.NoError(t, err)
			require.True(t, claimed)
			claimed, err = repo.ClaimHTTPOAuthRefresh(ctx, pool, stored, "claim-contender")
			require.NoError(t, err)
			require.False(t, claimed)
			require.NoError(t, repo.ReleaseHTTPOAuthRefresh(ctx, pool, repoOwner, "claim-holder"))
		})
	}
}

type workspaceOAuthRoundTripper func(*http.Request) (*http.Response, error)

func (fn workspaceOAuthRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}
