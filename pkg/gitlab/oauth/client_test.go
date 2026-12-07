package oauth

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestListProjectsFollowsGitLabPagination(t *testing.T) {
	t.Parallel()

	var fixtureOrigin string
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer access-token" {
			t.Errorf("Authorization = %q, want bearer token", got)
		}
		if got := r.URL.Query().Get("membership"); got != "true" {
			t.Errorf("membership = %q, want true", got)
		}
		if r.URL.Query().Get("page") == "1" {
			w.Header().Set("X-Next-Page", "2")
			_, _ = fmt.Fprintf(w, `[{"id":1,"name":"One","path_with_namespace":"acme/one","web_url":%q,"http_url_to_repo":%q},{"id":3,"name":"Outside","web_url":%q,"http_url_to_repo":"https://other.example/acme/three.git"}]`, fixtureOrigin+"/acme/one", fixtureOrigin+"/acme/one.git", fixtureOrigin+"/acme/three")
			return
		}
		_, _ = fmt.Fprintf(w, `[{"id":2,"name":"Two","path_with_namespace":"acme/two","web_url":%q,"http_url_to_repo":%q}]`, fixtureOrigin+"/acme/two", fixtureOrigin+"/acme/two.git")
	}))
	fixtureOrigin = "http://" + server.Listener.Addr().String()
	server.Start()
	t.Cleanup(server.Close)

	client, err := New(Config{AllowPlaintext: true, ClientID: "id", ClientSecret: "secret", RedirectURI: "https://example.com/callback", BaseURL: server.URL})
	require.NoError(t, err)

	projects, err := client.ListProjects(t.Context(), "access-token")
	require.NoError(t, err)
	require.Len(t, projects, 2)
	require.Equal(t, int64(2), projects[1].ID)
}

func TestProjectWebURLMatchesConfiguredOrigin(t *testing.T) {
	t.Parallel()
	client := &Client{baseURL: "https://git.example.com/gitlab"}
	require.True(t, client.validRepositoryOrigin("https://GIT.example.com:443/gitlab/group/subgroup/repository"))
	require.False(t, client.validRepositoryOrigin("https://git.example.com:8443/gitlab/group/repository"))
	require.False(t, client.validRepositoryOrigin("https://other.example/gitlab/group/repository"))
	require.False(t, client.validRepositoryOrigin("https://user@git.example.com/gitlab/group/repository"))
	require.False(t, client.validRepositoryOrigin("http://git.example.com/gitlab/group/repository"))
	require.False(t, client.validRepositoryOrigin("/gitlab/group/repository"))
	client.baseURL = "https://bücher.example"
	require.True(t, client.validRepositoryOrigin("https://xn--bcher-kva.example:0443/repository"))
	client.baseURL = "https://[2001:db8::1]"
	require.True(t, client.validRepositoryOrigin("https://[2001:0db8:0:0::1]/repository"))
}

func TestConflictingGitLabIssuerBindingsPreventProviderRequests(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("conflicting issuer bindings dispatched a request")
		w.WriteHeader(http.StatusBadRequest)
	}))
	t.Cleanup(server.Close)
	client, err := New(Config{AllowPlaintext: true, ClientID: "id", ClientSecret: "secret", RedirectURI: "https://example.com/callback", BaseURL: server.URL})
	require.NoError(t, err)
	ctx := WithExpectedBaseURL(t.Context(), "https://gitlab.example.test")
	ctx = WithExpectedBaseURL(ctx, server.URL)
	ctx = WithExpectedBaseURL(ctx, server.URL)
	_, err = client.Refresh(ctx, "synthetic-refresh")
	require.ErrorIs(t, err, ErrDestinationChanged)
	_, err = client.ListProjects(ctx, "synthetic-access")
	require.ErrorIs(t, err, ErrDestinationChanged)
}

func TestGitLabProjectLookupChecksAuthorityBeforeDispatch(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("provider received a request after revocation")
		w.WriteHeader(http.StatusBadRequest)
	}))
	t.Cleanup(server.Close)
	client, err := New(Config{AllowPlaintext: true, ClientID: "id", ClientSecret: "secret", RedirectURI: "https://example.com/callback", BaseURL: server.URL})
	require.NoError(t, err)
	revoked := xerror.Forbidden(xerror.DataSource).Detail("test authority revoked")
	ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return revoked })
	_, err = client.GetProject(ctx, "synthetic-access", "42")
	require.ErrorIs(t, err, revoked)
}

func TestGuardedGitLabDiscardsRedirectResponses(t *testing.T) {
	t.Parallel()
	var base string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "/different")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTemporaryRedirect)
		switch r.URL.Path {
		case "/oauth/token":
			_, _ = w.Write([]byte(`{"access_token":"synthetic-access","refresh_token":"synthetic-refresh","expires_in":3600}`))
		case "/api/v4/projects/42":
			_, _ = w.Write([]byte(`{"id":42,"web_url":"` + base + `/group/source","http_url_to_repo":"` + base + `/group/source.git"}`))
		default:
			t.Errorf("unexpected GitLab request %s", r.URL.Path)
		}
	}))
	t.Cleanup(server.Close)
	base = server.URL
	client, err := New(Config{AllowPlaintext: true, ClientID: "id", ClientSecret: "secret", RedirectURI: "https://example.com/callback", BaseURL: base})
	require.NoError(t, err)
	ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return nil })
	refreshed, err := client.Refresh(ctx, "synthetic-refresh")
	require.Error(t, err)
	require.Empty(t, refreshed)
	project, err := client.GetProject(ctx, "synthetic-access", "42")
	require.Error(t, err)
	require.Empty(t, project)
}

func TestGitLabRejectsProjectsOutsideConfiguredCloneOrigin(t *testing.T) {
	t.Parallel()
	var fixtureOrigin string
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		project := fmt.Sprintf(`{"id":42,"name":"Reports","web_url":%q,"http_url_to_repo":"https://other.example/acme/reports.git"}`, fixtureOrigin+"/acme/reports")
		if r.URL.Path == "/api/v4/projects" {
			project = "[" + project + "]"
		}
		_, _ = w.Write([]byte(project))
	}))
	fixtureOrigin = "http://" + server.Listener.Addr().String()
	server.Start()
	t.Cleanup(server.Close)
	client, err := New(Config{
		ClientID: "id", ClientSecret: "secret", RedirectURI: "https://example.com/callback",
		BaseURL: server.URL, AllowPlaintext: true,
	})
	require.NoError(t, err)
	_, err = client.GetProject(t.Context(), "test-token", "42")
	require.ErrorContains(t, err, "outside its configured origin")
	_, err = client.ListProjects(t.Context(), "test-token")
	require.ErrorIs(t, err, xerror.Unavailable(xerror.DataSource))
	require.Contains(t, xerror.PublicDetail(err), "outside the configured instance origin")
}
