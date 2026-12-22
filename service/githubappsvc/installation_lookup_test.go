package githubappsvc

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	gogithub "github.com/google/go-github/v85/github"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres/githubapps"
)

type installationTransport func(*http.Request) *http.Response

func (f installationTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Body != nil {
		if err := r.Body.Close(); err != nil {
			return nil, fmt.Errorf("close synthetic request: %w", err)
		}
	}
	resp := f(r)
	resp.Request = r
	return resp, nil
}

func installationResponse(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(strings.NewReader(body))}
}

func TestInstallationLookupRequiresCompleteSelection(t *testing.T) {
	t.Parallel()
	const selected = `{"installations":[{"id":9,"app_id":3,"account":{"id":8,"login":"acme","type":"Organization"},"repository_selection":"selected"}]}`
	const repos = "/user/installations/9/repositories"
	const first = `{"repositories":[{"id":42,"full_name":"acme/a","name":"a","owner":{"login":"acme"}}]}`
	const second = `{"repositories":[{"id":43,"full_name":"acme/b","name":"b","owner":{"login":"acme"}}]}`
	unavailable := xerror.Unavailable(xerror.Organization)
	for _, tc := range []struct {
		name          string
		account       bool
		installations string
		failure       string
		wantErr       error
	}{
		{"installation across pages", false, selected, "", nil},
		{"account across pages", true, selected, "", nil},
		{"installation absent", false, `{"installations":[]}`, "", ErrInvalidInstall},
		{"account absent", true, `{"installations":[]}`, "", ErrInvalidInstall},
		{"installation page failed", false, selected, "/user/installations", unavailable},
		{"account page failed", true, selected, "/user/installations", unavailable},
		{"repository page failed", false, selected, repos, unavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			transport := installationTransport(func(r *http.Request) *http.Response {
				if r.URL.Path == "/login/oauth/access_token" {
					require.Equal(t, http.MethodPost, r.Method)
					return installationResponse(200, `{"access_token":"synthetic","token_type":"Bearer"}`)
				}
				require.Equal(t, "Bearer synthetic", r.Header.Get("Authorization"))
				page := r.URL.Query().Get("page")
				require.Contains(t, []string{"1", "2"}, page)
				if page == "2" && tc.failure == r.URL.Path {
					return installationResponse(503, `{"message":"offline"}`)
				}
				var body string
				switch r.URL.Path {
				case "/user/installations":
					body = tc.installations
					if page == "1" {
						body = `{"installations":[{"id":9,"app_id":4,"account":{"login":"acme"}}]}`
					}
				case repos:
					body = second
					if page == "1" {
						body = first
					}
				default:
					t.Fatalf("unexpected lookup %s", r.URL.Path)
				}
				resp := installationResponse(200, body)
				if page == "1" {
					resp.Header.Set("Link", "<"+r.URL.Path+"?page=2>; rel=\"next\"")
				}
				return resp
			})
			ctx := context.WithValue(t.Context(), oauth2.HTTPClient, &http.Client{Transport: transport})
			p := GitHubProvider{appID: 3, clientID: "client", clientSecret: "synthetic", callbackURL: "https://example.test/callback"}
			var got githubapps.VerifiedInstallation
			var err error
			if tc.account {
				got, err = p.VerifyAuthorizedInstallation(ctx, "code", "acme", 9)
			} else {
				got, err = p.VerifyInstallation(ctx, "code", 9)
			}
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				require.Zero(t, got)
				return
			}
			require.NoError(t, err)
			require.Equal(t, githubapps.VerifiedInstallation{InstallationID: 9, AccountID: 8, AccountLogin: "acme", AccountType: "Organization", RepositorySelection: "selected", Repositories: []githubapps.RepositoryBinding{
				{ID: 42, Name: "a", FullName: "acme/a", OwnerLogin: "acme"},
				{ID: 43, Name: "b", FullName: "acme/b", OwnerLogin: "acme"},
			}}, got)
		})
	}
}

func TestInstallationLookupRejectsExpiredAuthorization(t *testing.T) {
	t.Parallel()
	transport := installationTransport(func(r *http.Request) *http.Response {
		require.Equal(t, "/login/oauth/access_token", r.URL.Path)
		return installationResponse(400, `{"error":"invalid_grant"}`)
	})
	ctx := context.WithValue(t.Context(), oauth2.HTTPClient, &http.Client{Transport: transport})
	p := GitHubProvider{appID: 3, clientID: "client", clientSecret: "synthetic", callbackURL: "https://example.test/callback"}
	_, err := p.VerifyInstallation(ctx, "expired", 9)
	require.ErrorIs(t, err, xerror.InvalidCredentials())
	_, err = p.VerifyAuthorizedInstallation(ctx, "expired", "acme", 9)
	require.ErrorIs(t, err, xerror.InvalidCredentials())
	got, result, err := p.VerifyRepositoryInstallation(ctx, "expired", 9, repositoryBootstrapRequest())
	require.ErrorIs(t, err, xerror.InvalidCredentials())
	require.Zero(t, got)
	require.Nil(t, result)
}

func TestRepositorySelectionLimitAcrossPages(t *testing.T) {
	t.Parallel()
	for _, size := range []int{1000, 1001} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			page := 0
			transport := installationTransport(func(r *http.Request) *http.Response {
				page++
				require.Equal(t, fmt.Sprint(page), r.URL.Query().Get("page"))
				start := (page - 1) * 100
				require.Less(t, start, size)
				var rows []string
				for id := start + 1; id <= min(start+100, size); id++ {
					rows = append(rows, fmt.Sprintf(`{"id":%d}`, id))
				}
				resp := installationResponse(200, `{"repositories":[`+strings.Join(rows, ",")+`]}`)
				if start+100 < size {
					resp.Header.Set("Link", fmt.Sprintf(`</user/installations/9/repositories?page=%d>; rel="next"`, page+1))
				}
				return resp
			})
			client := gogithub.NewClient(&http.Client{Transport: transport})
			got, err := verifiedInstallation(t.Context(), client, &gogithub.Installation{ID: gogithub.Ptr(int64(9))})
			if size == 1000 {
				require.NoError(t, err)
				require.Len(t, got.Repositories, size)
				return
			}
			require.ErrorIs(t, err, ErrInvalidInstall)
			require.Zero(t, got)
		})
	}
}

func TestInstallationTokenHonorsDispatchDenialWithPKCS8Key(t *testing.T) {
	t.Parallel()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	der, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "app.pem")
	require.NoError(t, os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0o600))
	p, err := NewGitHubProvider(3, "client", "synthetic", "https://example.test/callback", path)
	require.NoError(t, err)
	ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return context.Canceled })
	token, err := p.InstallationToken(ctx, 9, []int64{42})
	require.ErrorAs(t, err, &providercall.DispatchDeniedError{})
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, token)
}

func TestInstallationTokenProviderFailures(t *testing.T) {
	t.Parallel()
	p := GitHubProvider{appID: 3}
	allow := func(context.Context) error { return nil }
	guarded := context.WithValue(t.Context(), proposalTokenAuthorizeKey{}, allow)
	for _, tc := range []struct {
		name      string
		ctx       context.Context
		purpose   RepositoryTokenPurpose
		want      error
		wantCalls int
	}{
		{"standard", t.Context(), "", xerror.Unavailable(xerror.Organization), 1},
		{"guarded", guarded, "", xerror.Unavailable(xerror.Organization), 1},
		{"proposal", guarded, RepositoryTokenProposalRead, xerror.Unavailable(xerror.Organization), 1},
		{"adoption", guarded, repositoryTokenBackendAdoption, ErrInvalidInstall, 1},
		{"missing adoption grant", t.Context(), repositoryTokenBackendAdoption, ErrInvalidInstall, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			transport := installationTransport(func(*http.Request) *http.Response {
				calls++
				return installationResponse(503, `{"message":"offline"}`)
			})
			client := gogithub.NewClient(&http.Client{Transport: transport})
			ctx := context.WithValue(tc.ctx, repositoryTokenPurposeKey{}, tc.purpose)
			token, err := p.installationToken(ctx, client, 9, []int64{42})
			require.ErrorIs(t, err, tc.want)
			require.Zero(t, token)
			require.Equal(t, tc.wantCalls, calls)
		})
	}
}
