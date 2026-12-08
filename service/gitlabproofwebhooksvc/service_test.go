package gitlabproofwebhooksvc

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	gitlabprovider "github.com/Braidplane/braidplane-core/pkg/gitprovider/gitlab"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/must"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/gitlabproofwebhooks"
)

func TestEnsureRecoversUnconfirmedSetupWithoutAnotherWrite(t *testing.T) {
	activateErr := xerror.Unavailable(xerror.DataSource).Detail("persist active binding")
	for _, scenario := range []string{"lost provider response", "lost activation commit", "different project", "missing hook", "provider rejected settings", "legacy failed row", "duplicate hook on Link page", "expired setup without hook", "provider list unavailable", "null hook list", "modern callback substitution", "expired setup with deleted hook", "failed edit with deleted hook", "invalid next page", "incomplete total pages"} {
		t.Run(scenario, func(t *testing.T) {
			retryMissingHook := scenario == "expired setup without hook" || scenario == "expired setup with deleted hook" || scenario == "failed edit with deleted hook"
			unconfirmedPagination := scenario == "invalid next page" || scenario == "incomplete total pages"
			var callback string
			var hookCalls, lookupCalls, rotations int
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "Bearer synthetic-access", r.Header.Get("Authorization"))
				assert.Empty(t, r.Header.Get("PRIVATE-TOKEN"))
				switch r.Method + " " + r.URL.EscapedPath() {
				case "GET /api/v4/projects/acme%2Frepo":
					writeGitLabJSON(t, w, map[string]any{"id": 42})
				case "POST /api/v4/projects/42/hooks":
					hookCalls++
					var payload map[string]any
					if !assert.NoError(t, json.NewDecoder(r.Body).Decode(&payload)) {
						return
					}
					callback, _ = payload["url"].(string)
					assert.NotEmpty(t, callback)
					if scenario == "provider rejected settings" && hookCalls == 1 {
						w.WriteHeader(http.StatusBadRequest)
						writeGitLabJSON(t, w, map[string]any{"message": callback + " " + payload["signing_token"].(string)})
						return
					}
					if scenario != "lost activation commit" && scenario != "provider rejected settings" &&
						(!retryMissingHook || hookCalls == 1) {
						w.WriteHeader(http.StatusBadGateway)
						return
					}
					writeGitLabJSON(t, w, map[string]any{"id": 9, "project_id": 42})
				case "PUT /api/v4/projects/42/hooks/9":
					rotations++
					var payload map[string]any
					if !assert.NoError(t, json.NewDecoder(r.Body).Decode(&payload)) {
						return
					}
					assert.Equal(t, "https://new-app.example"+strings.TrimPrefix(callback, "https://app.example"), payload["url"])
					writeGitLabJSON(t, w, map[string]any{"id": 9, "project_id": 42, "url": payload["url"]})
				case "GET /api/v4/projects/42/hooks":
					lookupCalls++
					if scenario == "provider list unavailable" {
						http.NotFound(w, r)
						return
					}
					if scenario == "duplicate hook on Link page" && r.URL.Query().Get("page") == "1" {
						w.Header().Set("Link", `<https://unsent.example.test/hooks?page=2>; rel="next"`)
					}
					if unconfirmedPagination {
						if scenario == "invalid next page" {
							w.Header().Set("X-Next-Page", "invalid")
						} else {
							w.Header().Set("X-Total-Pages", "2")
						}
						writeGitLabJSON(t, w, []string{})
						return
					}
					if scenario == "null hook list" {
						writeGitLabJSON(t, w, nil)
						return
					}
					projectID := 42
					if scenario == "different project" {
						projectID = 43
					}
					if scenario == "missing hook" || retryMissingHook {
						writeGitLabJSON(t, w, []string{})
						return
					}
					listedCallback := callback
					if scenario == "modern callback substitution" {
						listedCallback = "https://different.example" + strings.TrimPrefix(callback, "https://app.example")
					}
					writeGitLabJSON(t, w, []map[string]any{{
						"id": 9, "project_id": projectID, "url": listedCallback, "name": "Braidplane Proof",
						"merge_requests_events": true, "enable_ssl_verification": true, "signing_token_present": true,
					}})
				default:
					t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			t.Cleanup(server.Close)

			repo := &fakeBindingRepo{}
			if scenario == "lost activation commit" {
				repo.activateErr = activateErr
			}
			cipher, err := crypto.NewCredentialKeyring("initial", map[string][]byte{"initial": make([]byte, 32)}, make([]byte, 32))
			require.NoError(t, err)
			svc, err := New(testutil.FakeTransactionManager{}, repo, cipher, "https://app.example", gitprovider.Config{BaseURL: server.URL, AllowPrivateHosts: true, AllowPlaintext: true})
			require.NoError(t, err)
			ensure := func() error {
				return svc.Ensure(t.Context(), must.Slug("acme"), must.Slug("repo"), []byte(`{"repo_url":"https://gitlab.com/acme/repo.git"}`), []byte(`{"access_token":"synthetic-access"}`))
			}

			err = ensure()
			require.Equal(t, 1, hookCalls)
			require.Len(t, repo.saved, 1)
			require.Equal(t, int64(42), repo.saved[0].ProjectID)
			firstHash := repo.binding.RouteKeyHash
			if scenario == "provider rejected settings" {
				require.ErrorContains(t, err, "GitLab rejected the webhook settings")
				require.NotContains(t, err.Error(), callback)
				require.Equal(t, "failed", repo.binding.Status)
				require.NoError(t, ensure())
				require.Equal(t, 2, hookCalls)
				require.NotEqual(t, firstHash, repo.binding.RouteKeyHash)
				return
			}
			if scenario == "lost activation commit" {
				require.ErrorIs(t, err, activateErr)
				repo.activateErr = nil
			} else {
				require.ErrorIs(t, err, gitlabprovider.ErrProofWebhookSetupUnconfirmed)
			}
			require.Equal(t, "pending", repo.binding.Status)
			require.Empty(t, repo.failed)
			if scenario == "legacy failed row" {
				svc, err = New(testutil.FakeTransactionManager{}, repo, cipher, "https://new-app.example", gitprovider.Config{BaseURL: server.URL, AllowPrivateHosts: true, AllowPlaintext: true})
				require.NoError(t, err)
			}
			if scenario == "legacy failed row" {
				secrets, err := svc.decrypt(repo.binding)
				require.NoError(t, err)
				secrets.CallbackURL = ""
				repo.binding.Status = "failed"
				repo.binding.EncryptedSigningToken, err = svc.encrypt(repo.binding.Organization, repo.binding.DataSource, secrets)
				require.NoError(t, err)
			}
			if unconfirmedPagination || scenario == "provider list unavailable" || scenario == "null hook list" || scenario == "modern callback substitution" {
				repo.binding.RetryAvailable = true
				require.Error(t, ensure())
				require.Equal(t, 1, lookupCalls)
				require.Equal(t, 1, hookCalls)
				require.Equal(t, "pending", repo.binding.Status)
				require.Zero(t, rotations)
				return
			}
			if retryMissingHook {
				if scenario != "expired setup without hook" {
					repo.binding.HookID = 91
				}
				if scenario == "failed edit with deleted hook" {
					repo.binding.Status = "failed"
				}
				require.ErrorIs(t, ensure(), gitlabprovider.ErrProofWebhookSetupUnconfirmed)
				require.Equal(t, 1, lookupCalls)
				require.Equal(t, 1, hookCalls)
				repo.binding.RetryAvailable = true
				priorClaim := repo.binding.UpdatedAt
				require.NoError(t, ensure())
				require.Equal(t, 3, lookupCalls)
				require.Equal(t, 2, hookCalls)
				require.Equal(t, priorClaim, repo.saved[1].UpdatedAt)
				require.Equal(t, "active", repo.binding.Status)
				return
			}
			err = ensure()
			require.Equal(t, 1, hookCalls)
			if scenario == "legacy failed row" {
				require.Equal(t, 1, rotations)
				require.Len(t, repo.saved, 2)
			} else {
				require.Len(t, repo.saved, 1)
			}
			require.Equal(t, firstHash, repo.binding.RouteKeyHash)
			if scenario == "different project" || scenario == "missing hook" || scenario == "duplicate hook on Link page" {
				require.ErrorIs(t, err, gitlabprovider.ErrProofWebhookSetupUnconfirmed)
				require.Empty(t, repo.activated)
				return
			}
			require.NoError(t, err)
			require.Equal(t, "active", repo.binding.Status)
			require.Equal(t, int64(9), repo.binding.HookID)
		})
	}
}

func TestEnsureBoundUsesOnlyTheAuthorizedProject(t *testing.T) {
	for _, scenario := range []string{"no guard", "wrong issuer", "revoked at dispatch", "allowed"} {
		t.Run(scenario, func(t *testing.T) {
			var posted int
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				posted++
				assert.Equal(t, "POST /api/v4/projects/42/hooks", r.Method+" "+r.URL.Path)
				assert.Equal(t, "Bearer synthetic-access", r.Header.Get("Authorization"))
				writeGitLabJSON(t, w, map[string]any{"id": 9, "project_id": 42})
			}))
			t.Cleanup(server.Close)
			repo := &fakeBindingRepo{}
			cipher, err := crypto.NewCredentialKeyring("initial", map[string][]byte{"initial": make([]byte, 32)}, make([]byte, 32))
			require.NoError(t, err)
			svc, err := New(testutil.FakeTransactionManager{}, repo, cipher, "https://app.example", gitprovider.Config{BaseURL: server.URL, AllowPrivateHosts: true, AllowPlaintext: true})
			require.NoError(t, err)
			apiBaseURL := server.URL + "/api/v4"
			if scenario == "wrong issuer" {
				apiBaseURL = "https://wrong.example.test/api/v4"
			}
			ctx := t.Context()
			revoked := xerror.Forbidden(xerror.DataSource).Detail("synthetic authorization was revoked")
			if scenario != "no guard" {
				ctx = providercall.WithCheck(ctx, func(context.Context) error {
					if scenario == "revoked at dispatch" && len(repo.saved) > 0 {
						return revoked
					}
					return nil
				})
			}
			err = svc.EnsureBound(ctx, "acme", "repo", 42, apiBaseURL, "synthetic-access")
			switch scenario {
			case "allowed":
				require.NoError(t, err)
				require.Equal(t, 1, posted)
				require.Equal(t, "active", repo.binding.Status)
			case "revoked at dispatch":
				require.ErrorIs(t, err, revoked)
				require.Equal(t, "failed", repo.binding.Status)
				require.Zero(t, posted)
			default:
				require.Error(t, err)
				require.Empty(t, repo.saved)
				require.Zero(t, posted)
			}
		})
	}
}

func TestResolveAuthenticatesStoredRouteAndSecret(t *testing.T) {
	cipher, err := crypto.NewCredentialKeyring("initial", map[string][]byte{"initial": make([]byte, 32)}, make([]byte, 32))
	require.NoError(t, err)
	validSigningToken := "whsec_" + base64.StdEncoding.EncodeToString([]byte("01234567890123456789012345678901"))
	for _, tc := range []struct {
		name         string
		storedRoute  string
		storedHash   string
		signingToken string
		missing      bool
		wantErr      bool
	}{
		{name: "valid", storedRoute: "route", signingToken: validSigningToken},
		{name: "route mismatch", storedRoute: "other", signingToken: validSigningToken, wantErr: true},
		{name: "hash mismatch", storedRoute: "route", storedHash: "different", signingToken: validSigningToken, wantErr: true},
		{name: "empty signing token", storedRoute: "route", wantErr: true},
		{name: "missing binding", missing: true, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &fakeBindingRepo{}
			if !tc.missing {
				plaintext, marshalErr := json.Marshal(secretPayload{RouteKey: tc.storedRoute, SigningToken: tc.signingToken})
				require.NoError(t, marshalErr)
				encrypted, encryptErr := cipher.Seal(bindingScope(must.Slug("acme"), must.Slug("repo")), plaintext)
				require.NoError(t, encryptErr)
				routeHash := sha256.Sum256([]byte("route"))
				storedHash := fmt.Sprintf("%x", routeHash)
				if tc.storedHash != "" {
					storedHash = tc.storedHash
				}
				repo.binding = gitlabproofwebhooks.Binding{Organization: must.Slug("acme"), DataSource: must.Slug("repo"), ProjectID: 42, RouteKeyHash: storedHash, EncryptedSigningToken: encrypted}
			}
			svc, newErr := New(testutil.FakeTransactionManager{}, repo, cipher, "https://app.example", gitprovider.Config{})
			require.NoError(t, newErr)

			resolved, resolveErr := svc.Resolve(t.Context(), "route")
			if tc.wantErr {
				require.Error(t, resolveErr)
				return
			}
			require.NoError(t, resolveErr)
			assert.Equal(t, validSigningToken, resolved.SigningToken)
			assert.Equal(t, must.Slug("acme"), resolved.Organization)
			assert.Equal(t, "repo", resolved.Authority.ProviderConnectionID)
			assert.Equal(t, "42", resolved.Authority.RepositoryID)
		})
	}
}

func TestEnsureRejectsConcurrentSetupBeforeWebhookActivation(t *testing.T) {
	var hookCalls int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			writeGitLabJSON(t, w, map[string]any{"id": 42})
			return
		}
		hookCalls++
	}))
	t.Cleanup(server.Close)
	repo := &fakeBindingRepo{claimErr: gitlabproofwebhooks.ErrSetupInProgress}
	cipher, err := crypto.NewCredentialKeyring("initial", map[string][]byte{"initial": make([]byte, 32)}, make([]byte, 32))
	require.NoError(t, err)
	svc, err := New(testutil.FakeTransactionManager{}, repo, cipher, "https://app.example", gitprovider.Config{BaseURL: server.URL, AllowPrivateHosts: true, AllowPlaintext: true})
	require.NoError(t, err)

	err = svc.Ensure(t.Context(), must.Slug("acme"), must.Slug("repo"), []byte(`{"repo_url":"https://gitlab.com/acme/repo.git"}`), []byte(`{"access_token":"token"}`))
	require.ErrorIs(t, err, gitlabproofwebhooks.ErrSetupInProgress)
	assert.Zero(t, hookCalls)
}

func TestEnsureReplacesWebhookAfterRepositoryChange(t *testing.T) {
	for _, projectID := range []int64{41, 42} {
		t.Run(fmt.Sprint(projectID), func(t *testing.T) {
			var hookCalls int
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.Method + " " + r.URL.EscapedPath() {
				case "GET /api/v4/projects/acme%2Frepo":
					writeGitLabJSON(t, w, map[string]any{"id": 42})
				case "POST /api/v4/projects/42/hooks":
					hookCalls++
					writeGitLabJSON(t, w, map[string]any{"id": 10, "project_id": 42})
				default:
					t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			t.Cleanup(server.Close)
			repo := &fakeBindingRepo{binding: gitlabproofwebhooks.Binding{ProjectID: projectID, HookID: 9, Status: "active"}}
			cipher, err := crypto.NewCredentialKeyring("initial", map[string][]byte{"initial": make([]byte, 32)}, make([]byte, 32))
			require.NoError(t, err)
			svc, err := New(testutil.FakeTransactionManager{}, repo, cipher, "https://app.example", gitprovider.Config{BaseURL: server.URL, AllowPrivateHosts: true, AllowPlaintext: true})
			require.NoError(t, err)
			require.NoError(t, svc.Ensure(t.Context(), must.Slug("acme"), must.Slug("repo"), []byte(`{"repo_url":"https://gitlab.com/acme/repo.git"}`), []byte(`{"access_token":"token"}`)))
			if projectID == 42 {
				assert.Zero(t, hookCalls)
				assert.Empty(t, repo.saved)
			} else {
				assert.Equal(t, 1, hookCalls)
				require.Len(t, repo.saved, 1)
				assert.Zero(t, repo.saved[0].HookID)
				assert.Equal(t, int64(42), repo.saved[0].ProjectID)
			}
		})
	}
}

func TestEnsureDoesNotDispatchAnExpiredSetupClaim(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "GET /api/v4/projects/acme%2Frepo", r.Method+" "+r.URL.EscapedPath())
		writeGitLabJSON(t, w, map[string]any{"id": 42})
	}))
	t.Cleanup(server.Close)
	repo := &fakeBindingRepo{expireClaim: true}
	cipher, err := crypto.NewCredentialKeyring("initial", map[string][]byte{"initial": make([]byte, 32)}, make([]byte, 32))
	require.NoError(t, err)
	svc, err := New(testutil.FakeTransactionManager{}, repo, cipher, "https://app.example", gitprovider.Config{BaseURL: server.URL, AllowPrivateHosts: true, AllowPlaintext: true})
	require.NoError(t, err)
	require.ErrorIs(t, svc.Ensure(t.Context(), "acme", "repo", []byte(`{"repo_url":"https://gitlab.com/acme/repo.git"}`), []byte(`{"access_token":"synthetic-access"}`)), gitlabproofwebhooks.ErrSetupInProgress)
	require.Empty(t, repo.activated)
	require.Empty(t, repo.failed)
	require.Equal(t, "pending", repo.binding.Status)
}

type fakeBindingRepo struct {
	expireClaim bool
	saved       []gitlabproofwebhooks.Binding
	activated   []gitlabproofwebhooks.Binding
	failed      []gitlabproofwebhooks.Binding
	binding     gitlabproofwebhooks.Binding
	activateErr error
	claimErr    error
}

func (r *fakeBindingRepo) GetByDataSource(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (gitlabproofwebhooks.Binding, error) {
	if r.binding.ProjectID == 0 {
		return gitlabproofwebhooks.Binding{}, gitlabproofwebhooks.ErrNotFound
	}
	return r.binding, nil
}

func (r *fakeBindingRepo) GetByRoute(_ context.Context, _ postgres.DBTX, routeKeyHash string) (gitlabproofwebhooks.Binding, error) {
	if r.binding.RouteKeyHash == "" || r.binding.RouteKeyHash != routeKeyHash {
		return gitlabproofwebhooks.Binding{}, gitlabproofwebhooks.ErrNotFound
	}
	return r.binding, nil
}

func (r *fakeBindingRepo) ClaimSetup(_ context.Context, _ postgres.DBTX, binding gitlabproofwebhooks.Binding) (pgtype.Timestamptz, error) {
	if r.claimErr != nil {
		return pgtype.Timestamptz{}, r.claimErr
	}
	if r.binding.UpdatedAt != binding.UpdatedAt {
		return pgtype.Timestamptz{}, gitlabproofwebhooks.ErrSetupInProgress
	}
	r.saved = append(r.saved, binding)
	binding.Status = "pending"
	binding.UpdatedAt = pgtype.Timestamptz{Time: time.Unix(int64(len(r.saved)), 0), Valid: true}
	binding.DispatchAvailable = !r.expireClaim
	r.binding = binding
	return binding.UpdatedAt, nil
}

func (r *fakeBindingRepo) Activate(_ context.Context, _ postgres.DBTX, binding gitlabproofwebhooks.Binding) error {
	if r.activateErr != nil {
		return r.activateErr
	}
	if r.binding.UpdatedAt != binding.UpdatedAt {
		return gitlabproofwebhooks.ErrNotFound
	}
	r.activated = append(r.activated, binding)
	binding.Status = "active"
	r.binding = binding
	return nil
}

func (r *fakeBindingRepo) FailSetup(_ context.Context, _ postgres.DBTX, binding gitlabproofwebhooks.Binding) error {
	r.failed = append(r.failed, binding)
	r.binding.Status = "failed"
	return nil
}

func writeGitLabJSON(t *testing.T, w http.ResponseWriter, value any) {
	t.Helper()
	w.Header().Set("Content-Type", "application/json")
	assert.NoError(t, json.NewEncoder(w).Encode(value))
}
