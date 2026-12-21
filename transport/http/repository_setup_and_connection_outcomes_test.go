package http

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/githubapps"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/githubappsvc"
)

type repositoryCallbackInstallationStore struct {
	callbackIntentRepository
	reads        []slug.Slug
	installation *githubapps.Installation
	err          error
}

func (r *repositoryCallbackInstallationStore) GetInstallation(_ context.Context, _ postgres.DBTX, org slug.Slug) (*githubapps.Installation, error) {
	r.reads = append(r.reads, org)
	return r.installation, r.err
}

func (r *repositoryCallbackInstallationStore) ListRepositories(_ context.Context, _ postgres.DBTX, org slug.Slug) ([]githubapps.RepositoryBinding, error) {
	r.reads = append(r.reads, org)
	return []githubapps.RepositoryBinding{{ID: 42, FullName: "team/orders"}}, nil
}

func TestGitHubRepositoryCallbackRequiresInstallationBinding(t *testing.T) {
	state := strings.Repeat("s", 40)
	unavailable := xerror.Unavailable(xerror.Organization)
	for _, tc := range []struct {
		name                 string
		completeErr, readErr error
		bound                bool
		status               int
	}{
		{"failed setup", unavailable, nil, false, http.StatusUnprocessableEntity},
		{"lookup down", nil, unavailable, false, http.StatusUnprocessableEntity},
		{"missing binding", nil, nil, false, 400},
		{"completed", nil, nil, true, 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &repositoryCallbackInstallationStore{err: tc.readErr}
			repo.stateHash = fmt.Sprintf("%x", sha256.Sum256([]byte(state)))
			repo.intent = githubapps.Intent{ID: 1, Organization: "acme", Actor: "alice", RepositorySetupSlug: "setup-one", ExpiresAt: time.Now().Add(time.Minute)}
			if tc.bound {
				repo.installation = &githubapps.Installation{InstallationID: 9, AccountLogin: "team"}
			}
			svc, err := githubappsvc.New(testutil.FakeTransactionManager{}, repo, &blockedCallbackProvider{}, eventtest.NewProducer(nil), "https://github.com/apps/fixture/installations/new")
			require.NoError(t, err)
			calls := 0
			setup := repositorySetupFake{complete: func(_ context.Context, o, id slug.Slug, actor model.EventActor, auth model.GitHubRepositoryAuthorization) (*model.ProjectRepositorySetup, error) {
				calls++
				assert.Equal(t, slug.Slug("acme"), o)
				assert.Equal(t, slug.Slug("setup-one"), id)
				assert.Equal(t, slug.Slug("alice"), actor.UserSlugValue())
				assert.Equal(t, state, auth.State)
				assert.Equal(t, "synthetic-code", auth.Code)
				assert.Equal(t, int64(9), auth.InstallationID)
				return &model.ProjectRepositorySetup{Slug: id, ProjectSlug: "ops", FailureCode: "source_test_required", RepositoryID: "42"}, tc.completeErr
			}}
			app, store := newTestApp(t, testServerConfig{authService: environmentRepositoryProofAuth(true), githubAppService: svc, repositorySetupService: setup})
			path := "/github-app-connection/callback?state=" + state + "&code=synthetic-code&installation_id=9"
			resp := authenticatedRequest(t, app, store, "alice", jsonRequest(t, http.MethodGet, path, nil))
			defer func() { require.NoError(t, resp.Body.Close()) }()
			require.Equal(t, tc.status, resp.StatusCode)
			require.Equal(t, 1, calls)
			switch {
			case tc.completeErr != nil:
				require.Empty(t, repo.reads)
			case !tc.bound:
				require.Equal(t, []slug.Slug{"acme"}, repo.reads)
			default:
				require.Equal(t, []slug.Slug{"acme", "acme"}, repo.reads)
				var result api.GitHubAppConnection
				require.NoError(t, json.NewDecoder(resp.Body).Decode(&result))
				require.Equal(t, "acme", result.OrganizationSlug)
				require.Len(t, result.Repositories, 1)
				require.Equal(t, "team/orders", result.Repositories[0].FullName)
				require.NotNil(t, result.RepositorySetup)
				require.Equal(t, "setup-one", result.RepositorySetup.Slug)
				require.Equal(t, new("source_test_required"), result.RepositorySetup.FailureCode)
			}
		})
	}
}

func TestRepositorySetupLookupFailuresAndAbsentAuthorization(t *testing.T) {
	const path = "projects/ops/repository-setup"
	body := map[string]any{"state": "state", "code": "synthetic-code", "installation_id": 9}
	var calls []slug.Slug
	lookup := func(o, p, id slug.Slug) (*model.ProjectRepositorySetup, error) {
		assert.Equal(t, slug.Slug("acme"), o)
		assert.Equal(t, slug.Slug("ops"), p)
		calls = append(calls, id)
		return nil, xerror.Unavailable(xerror.Organization)
	}
	service := repositorySetupFake{
		get: func(_ context.Context, o, p slug.Slug) (*model.ProjectRepositorySetup, error) {
			return lookup(o, p, "")
		},
		attempt: func(_ context.Context, o, p, id slug.Slug) (*model.ProjectRepositorySetup, error) {
			return lookup(o, p, id)
		},
	}
	cfg := testServerConfig{authService: environmentRepositoryProofAuth(true), repositorySetupService: service}
	checkEnvironmentRepositoryProofResponse(t, cfg, "GET", path, nil, http.StatusUnprocessableEntity)
	checkEnvironmentRepositoryProofResponse(t, cfg, "GET", path+"s/setup-one", nil, http.StatusUnprocessableEntity)
	checkEnvironmentRepositoryProofResponse(t, cfg, "POST", path+"/github-authorization", body, http.StatusUnprocessableEntity)
	require.Equal(t, []slug.Slug{"", "setup-one", ""}, calls)
	service.get = func(context.Context, slug.Slug, slug.Slug) (*model.ProjectRepositorySetup, error) {
		return nil, nil //nolint:nilnil // No current setup maps to 204 on read and prevents authorization.
	}
	cfg.repositorySetupService = service
	checkEnvironmentRepositoryProofResponse(t, cfg, "GET", path, nil, 204)
	checkEnvironmentRepositoryProofResponse(t, cfg, "POST", path+"/github-authorization", body, 400)
}

type gitLabDiscoveryEnabledCredentials struct{ *fakeCredentialsService }

func (gitLabDiscoveryEnabledCredentials) GitLabRepositoryDiscoveryAvailable() bool { return true }

func TestOrganizationGitLabConnectionMapsCredentialFailures(t *testing.T) {
	unavailable := xerror.Unavailable(xerror.Organization)
	var calls []slug.Slug
	credentials := &fakeCredentialsService{
		GetOrganizationGitLabConnectionFn: func(_ context.Context, o slug.Slug) (credentialssvc.OrganizationGitLabConnection, error) {
			calls = append(calls, o)
			return credentialssvc.OrganizationGitLabConnection{}, unavailable
		},
		CreateOrganizationGitLabConnectionFn: func(_ context.Context, input credentialssvc.CreateOrganizationGitLabConnectionParams) (credentialssvc.OrganizationGitLabConnection, error) {
			calls = append(calls, input.OrganizationSlug)
			return credentialssvc.OrganizationGitLabConnection{}, unavailable
		},
		RevokeFn: func(_ context.Context, input credentialssvc.RevokeParams) (credentialssvc.CredentialMetadata, error) {
			calls = append(calls, input.Owner.OrgSlug)
			return credentialssvc.CredentialMetadata{}, unavailable
		},
		RefreshFn: func(_ context.Context, input credentialssvc.RefreshGrantParams) (credentialssvc.CredentialMetadata, error) {
			calls = append(calls, input.Owner.OrgSlug)
			return credentialssvc.CredentialMetadata{}, unavailable
		},
		ListOrganizationGitLabRepositoriesFn: func(_ context.Context, o slug.Slug) ([]credentialssvc.ProviderRepository, error) {
			calls = append(calls, o)
			return nil, unavailable
		},
	}
	cfg := testServerConfig{authService: environmentRepositoryProofAuth(true), credentialsService: credentials}
	checkEnvironmentRepositoryProofResponse(t, cfg, "GET", "gitlab-connection", nil, http.StatusUnprocessableEntity)
	checkEnvironmentRepositoryProofResponse(t, cfg, "POST", "gitlab-connection/authorization", map[string]bool{"include_write_scopes": false}, http.StatusUnprocessableEntity)
	checkEnvironmentRepositoryProofResponse(t, cfg, "DELETE", "gitlab-connection", nil, http.StatusUnprocessableEntity)
	data := checkEnvironmentRepositoryProofResponse(t, cfg, "POST", "gitlab-connection/refresh", nil, http.StatusBadRequest)
	require.Contains(t, string(data), "PROVIDER_NOT_CONFIGURED")
	cfg.credentialsService = gitLabDiscoveryEnabledCredentials{credentials}
	checkEnvironmentRepositoryProofResponse(t, cfg, "POST", "gitlab-connection/refresh", nil, http.StatusUnprocessableEntity)
	checkEnvironmentRepositoryProofResponse(t, cfg, "GET", "gitlab-connection/repositories", nil, http.StatusUnprocessableEntity)
	require.Equal(t, []slug.Slug{"acme", "acme", "acme", "acme", "acme"}, calls)
}

func TestGitHubInstallationStartRecordsOrganizationIntent(t *testing.T) {
	repo := &repositoryCallbackInstallationStore{err: xerror.Unavailable(xerror.Organization)}
	const install = "https://github.com/apps/fixture/installations/new"
	svc, err := githubappsvc.New(testutil.FakeTransactionManager{}, repo, &blockedCallbackProvider{}, eventtest.NewProducer(nil), install)
	require.NoError(t, err)
	cfg := testServerConfig{authService: environmentRepositoryProofAuth(true), githubAppService: svc}
	checkEnvironmentRepositoryProofResponse(t, cfg, "GET", "github-app-connection", nil, http.StatusUnprocessableEntity)
	require.Equal(t, []slug.Slug{"acme"}, repo.reads)
	checkEnvironmentRepositoryProofResponse(t, cfg, "POST", "github-app-connection/authorize", []string{"invalid"}, 400)
	var result api.GitHubAppInstallStart
	require.NoError(t, json.Unmarshal(checkEnvironmentRepositoryProofResponse(t, cfg, "POST", "github-app-connection/install", nil, 200), &result))
	require.True(t, strings.HasPrefix(result.AuthorizationUrl, install+"?state="))
	require.Equal(t, slug.Slug("acme"), repo.intent.Organization)
	require.Equal(t, "johndoe", repo.intent.Actor)
	require.Empty(t, repo.intent.RepositorySetupSlug)
}
