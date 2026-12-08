package pipelinegit

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type repositoryGrantFake struct {
	mu         sync.Mutex
	connection credentialssvc.OrganizationGitLabConnection
	runtime    credentialssvc.RuntimeCredential
	resolved   bool
	params     credentialssvc.ResolveRuntimeCredentialParams
}

func (f *repositoryGrantFake) GetOrganizationGitLabConnection(_ context.Context, org slug.Slug) (credentialssvc.OrganizationGitLabConnection, error) {
	if org != "acme" {
		panic("wrong organization")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.connection, nil
}

func (f *repositoryGrantFake) ResolveRuntimeCredential(_ context.Context, p credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
	if p.Owner.OrgSlug != "acme" || p.Owner.Kind != credentialssvc.CredentialOwnerKindOrganizationGitLab {
		panic("wrong credential owner")
	}
	f.resolved = true
	f.params = p
	return f.runtime, nil
}

func TestManagedRepositoryRequiresActiveAPIGrant(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status credentialssvc.CredentialStatus
		scopes []string
	}{
		{"read only", credentialssvc.CredentialStatusActive, []string{"read_api"}},
		{"repository write only", credentialssvc.CredentialStatusActive, []string{"write_repository"}},
		{"revoked", credentialssvc.CredentialStatusRevoked, []string{"api"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRepositoryWriterFixture()
			f.connection.Credential.Status = tc.status
			f.connection.Credential.OAuth.Scopes = tc.scopes
			b, err := NewManagedRepositoryBootstrapper(f, gitprovider.Config{})
			require.NoError(t, err)
			_, err = b.BootstrapGitLabRepository(t.Context(), "acme", gitprovider.RepositoryBootstrapRequest{})
			require.ErrorContains(t, err, "API write permission")
			require.False(t, f.resolved)
		})
	}
}

func TestManagedRepositoryUsesFreshOrganizationOAuthGrant(t *testing.T) {
	var marker string
	requests := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		assert.Equal(t, "Bearer isolated-test-grant", r.Header.Get("Authorization"))
		assert.Empty(t, r.Header.Get("PRIVATE-TOKEN"))
		w.Header().Set("Content-Type", "application/json")
		switch r.Method + " " + r.URL.EscapedPath() {
		case "GET /api/v4/projects/alice%2Fpipelines":
			w.WriteHeader(http.StatusNotFound)
		case "GET /api/v4/namespaces/alice":
			_, _ = w.Write([]byte(`{"id":3,"kind":"user","full_path":"alice"}`))
		case "POST /api/v4/projects":
			var body map[string]any
			assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
			marker = body["description"].(string)
			assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"id": 42, "visibility": "private", "description": marker, "path_with_namespace": "alice/pipelines", "http_url_to_repo": "https://gitlab.com/alice/pipelines.git"}))
		case "POST /api/v4/projects/42/repository/commits":
			_, _ = w.Write([]byte(`{"id":"initial-sha"}`))
		case "PUT /api/v4/projects/42":
			_, _ = w.Write([]byte(`{"id":42}`))
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.EscapedPath())
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer srv.Close()
	f := newRepositoryWriterFixture()
	b, err := NewManagedRepositoryBootstrapper(f, gitprovider.Config{BaseURL: srv.URL + "/api/v4", AllowPrivateHosts: true, AllowPlaintext: true})
	require.NoError(t, err)
	got, err := b.BootstrapGitLabRepository(t.Context(), "acme", gitprovider.RepositoryBootstrapRequest{Owner: "alice", Name: "pipelines", DefaultBranch: "main", Marker: "repo-isolated", Files: []gitprovider.RepositoryFile{{Path: "README.md", Content: "safe"}}})
	require.NoError(t, err)
	require.Equal(t, "42", got.RepositoryID)
	require.True(t, f.resolved)
	require.Equal(t, srv.URL, f.params.ExpectedGitLabInstance)
	require.Equal(t, f.runtime.Version, f.params.ExpectedVersion)
	require.False(t, f.params.RequireUnexpired)
	require.NotEmpty(t, marker)
	require.Equal(t, 5, requests)
}

func newRepositoryWriterFixture() *repositoryGrantFake {
	now := time.Now()
	saved := credentialssvc.CredentialMetadata{
		Slug: "gitlab-writer", UpdatedAt: now, Kind: credentialssvc.CredentialKindOAuth2Grant, Status: credentialssvc.CredentialStatusActive,
		OAuth: credentialssvc.CredentialOAuthMetadata{
			Provider: "gitlab", Scopes: []string{"api"}, Account: credentialssvc.ProviderAccount{ID: "42"},
			AccessTokenExpiresAt: now.Add(time.Hour),
		},
	}
	return &repositoryGrantFake{
		connection: credentialssvc.OrganizationGitLabConnection{Credential: saved},
		runtime: credentialssvc.RuntimeCredential{
			Kind:          credentialssvc.CredentialKindOAuth2Grant,
			Version:       credentialssvc.RuntimeCredentialVersion(saved.Slug, saved.UpdatedAt),
			PlaintextJSON: []byte(`{"access_token":"isolated-test-grant"}`),
		},
	}
}

func TestManagedRepositoryStopsProviderWritesWhenWriterGrantChanges(t *testing.T) {
	f := newRepositoryWriterFixture()
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		switch r.Method + " " + r.URL.EscapedPath() {
		case "GET /scm/api/v4/projects/alice%2Fpipelines":
			w.WriteHeader(http.StatusNotFound)
		case "GET /scm/api/v4/namespaces/alice":
			_, _ = w.Write([]byte(`{"id":3,"kind":"user","full_path":"alice"}`))
		case "POST /scm/api/v4/projects":
			var body map[string]any
			assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
			f.mu.Lock()
			f.connection.Credential.UpdatedAt = f.connection.Credential.UpdatedAt.Add(time.Second)
			f.mu.Unlock()
			assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{
				"id": 42, "visibility": "private", "description": body["description"], "path_with_namespace": "alice/pipelines",
				"http_url_to_repo": "https://gitlab.example/scm/alice/pipelines.git",
			}))
		default:
			t.Errorf("provider request after rotation: %s %s", r.Method, r.URL.EscapedPath())
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	t.Cleanup(srv.Close)
	bootstrap, err := NewManagedRepositoryBootstrapper(f, gitprovider.Config{
		BaseURL: srv.URL + "/scm", AllowPrivateHosts: true, AllowPlaintext: true,
	})
	require.NoError(t, err)
	var guardedRequests int
	ctx := providercall.WithCheck(delegatedRepositoryBootstrapContext(t), func(context.Context) error {
		guardedRequests++
		return nil
	})
	got, err := bootstrap.BootstrapGitLabRepository(ctx, "acme", gitprovider.RepositoryBootstrapRequest{
		Owner: "alice", Name: "pipelines", DefaultBranch: "main", Marker: "repo-isolated",
		Files: []gitprovider.RepositoryFile{{Path: "README.md", Content: "safe"}},
	})
	require.Error(t, err)
	require.NotNil(t, got)
	require.Equal(t, "42", got.RepositoryID)
	require.Empty(t, got.HeadSHA)
	require.EqualValues(t, 3, requests.Load())
	require.GreaterOrEqual(t, guardedRequests, 4)
	require.True(t, f.params.RequireUnexpired)
	require.Equal(t, srv.URL+"/scm", f.params.ExpectedGitLabInstance)
}

func TestManagedRepositoryRejectsRetryOnDifferentGitLabInstance(t *testing.T) {
	for _, test := range []struct {
		name, configured, expected string
	}{
		{"different installation path", "https://gitlab.example.test/scm", "https://gitlab.example.test/other"},
		{"embedded user info", "https://fixture:synthetic@gitlab.example.test/scm", ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newRepositoryWriterFixture()
			bootstrap, err := NewManagedRepositoryBootstrapper(f, gitprovider.Config{BaseURL: test.configured})
			require.NoError(t, err)
			_, err = bootstrap.BootstrapGitLabRepository(t.Context(), "acme", gitprovider.RepositoryBootstrapRequest{
				Marker: "repo-isolated", ExpectedRepositoryID: "42", ExpectedInstance: test.expected,
			})
			require.ErrorIs(t, err, credentialssvc.ErrGitLabRepositoryGrantUnverified)
			require.False(t, f.resolved)
		})
	}
}

func TestManagedRepositoryRejectsDelegationWithoutDispatchCheck(t *testing.T) {
	f := newRepositoryWriterFixture()
	bootstrap, err := NewManagedRepositoryBootstrapper(f, gitprovider.Config{})
	require.NoError(t, err)
	ctx := delegatedRepositoryBootstrapContext(t)
	request := gitprovider.RepositoryBootstrapRequest{Marker: "repo-isolated"}
	_, err = bootstrap.BootstrapGitLabRepository(ctx, "acme", request)
	require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
	guarded := providercall.WithCheck(ctx, func(context.Context) error { return nil })
	_, err = bootstrap.BootstrapGitLabRepository(guarded, "other-tenant", request)
	require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
	_, err = bootstrap.BootstrapGitLabRepository(guarded, "acme", gitprovider.RepositoryBootstrapRequest{})
	require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
	require.False(t, f.resolved)
}

func delegatedRepositoryBootstrapContext(t *testing.T) context.Context {
	t.Helper()
	return authorization.WithDelegatedPrincipal(t.Context(), authorization.DelegatedPrincipal{
		Organization: "acme", User: "member", PrincipalID: "member:42",
	}, nil, func(context.Context, postgres.DBTX) error { return nil })
}
