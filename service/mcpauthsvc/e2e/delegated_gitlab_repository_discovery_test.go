package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	gitlaboauth "github.com/Braidplane/braidplane-core/pkg/gitlab/oauth"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/service/admissionsvc"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	gitlabprovider "github.com/Braidplane/braidplane-core/service/credentialssvc/provider/gitlab"
	transport "github.com/Braidplane/braidplane-core/transport/http"
)

type issuerlessGitLabFixture struct{ *gitlabprovider.Adapter }

func (p issuerlessGitLabFixture) ExchangeCode(ctx context.Context, params credentialssvc.ExchangeCodeParams) (credentialssvc.OAuthTokenSet, error) {
	tokens, err := p.Adapter.ExchangeCode(ctx, params)
	tokens.GitLabBaseURL = ""
	return tokens, err
}

func checkGitLabRepositoryDiscovery(t *testing.T, db *pgxpool.Pool, credentials credentialssvc.Service, providers credentialssvc.ProviderRegistry,
	admission *observedAdmission, reader, writer, machine, nativeKey string, request func(*testing.T, string, string, string, string, int) string,
	modern, legacy mcpFixtureCall, server *transport.Server,
) {
	t.Helper()
	ctx := t.Context()
	const tool = "list_organization_gitlab_repositories"
	const path = "/organizations/first/gitlab-connection/repositories"
	const access = "synthetic-gitlab-repository-access"
	const wrongAccess = "synthetic-gitlab-other-account"
	var pageCalls, accountCalls, accountID, refreshes atomic.Int32
	var revokeBetweenPages, removeSourcePermission, revokeDuringRefresh, wrongRenewal, oversizedInventory atomic.Bool
	var omitInitialScopes, omitRenewedScopes, emptyRenewedScopes, nullRenewedScopes atomic.Bool
	var widenRenewedScopes, changeRefreshSource atomic.Bool
	var malformedRenewal, missingRenewalToken, expireDuringAccountCheck, redirectRenewal atomic.Bool
	var truncatedRenewal, oversizedRenewal, junkAfterRenewal atomic.Bool
	accountID.Store(42)
	origin := ""
	mock := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		wrongAccountCheck := r.URL.Path == "/api/v4/user" && r.Header.Get("Authorization") == "Bearer "+wrongAccess
		if r.URL.Path != "/oauth/token" && r.Header.Get("Authorization") != "Bearer "+access && !wrongAccountCheck {
			t.Error("GitLab fixture received the wrong credential")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.Path {
		case "/oauth/token":
			r.Body = http.MaxBytesReader(w, r.Body, 4<<10)
			if err := r.ParseForm(); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			token := access
			scope := "read_user read_api read_repository"
			renewal := r.PostForm.Get("grant_type") == "refresh_token"
			if !renewal && omitInitialScopes.Swap(false) {
				_, _ = fmt.Fprintf(w, `{"access_token":%q,"refresh_token":"synthetic-renewal","expires_in":3600}`, token)
				return
			}
			if renewal {
				refreshes.Add(1)
				if revokeDuringRefresh.Swap(false) {
					_, err := db.Exec(r.Context(), `
						UPDATE mcp_oauth_grants SET revoked_at=clock_timestamp()
						WHERE grant_id=(SELECT grant_id FROM mcp_oauth_credentials WHERE credential_hash=$1)`,
						oauthflow.HashState(writer))
					if err != nil {
						t.Errorf("revoke synthetic refresh grant: %v", err)
						w.WriteHeader(http.StatusInternalServerError)
						return
					}
				}
				if changeRefreshSource.Swap(false) {
					_, err := db.Exec(r.Context(), `UPDATE data_sources SET config=jsonb_set(config,'{base_path}','"changed"'),
						connection_test_revision=connection_test_revision+1 WHERE id=3830`)
					if err != nil {
						t.Errorf("edit synthetic refresh source: %v", err)
						w.WriteHeader(http.StatusInternalServerError)
						return
					}
				}
				if truncatedRenewal.Swap(false) {
					w.Header().Set("Content-Length", "512")
					_, _ = fmt.Fprintf(w, `{"access_token":%q,"refresh_token":"synthetic-renewal","expires_in":3600}`, token)
					return
				}
				if oversizedRenewal.Swap(false) {
					_, _ = fmt.Fprint(w, strings.Repeat("x", 1<<20+1))
					return
				}
				if junkAfterRenewal.Swap(false) {
					_, _ = fmt.Fprintf(w, `{"access_token":%q,"refresh_token":"synthetic-renewal","expires_in":3600} junk`, token)
					return
				}
				if redirectRenewal.Swap(false) {
					w.Header().Set("Location", "/unexpected-renewal-target")
					w.WriteHeader(http.StatusFound)
					_, _ = fmt.Fprint(w, `{"error":"invalid_grant"}`)
					return
				}
				if malformedRenewal.Swap(false) {
					_, _ = fmt.Fprint(w, `{"refresh_token":"synthetic-renewal"`)
					return
				}
				if missingRenewalToken.Swap(false) {
					_, _ = fmt.Fprint(w, `{"refresh_token":"synthetic-renewal","expires_in":3600}`)
					return
				}
				if expireDuringAccountCheck.Load() {
					_, _ = fmt.Fprintf(w, `{"access_token":%q,"refresh_token":"synthetic-renewal","expires_in":1,"scope":%q}`, token, scope)
					return
				}
				if wrongRenewal.Load() {
					token = wrongAccess
				}
				if widenRenewedScopes.Swap(false) {
					scope += " api"
				}
				if emptyRenewedScopes.Swap(false) {
					scope = ""
				}
				if nullRenewedScopes.Swap(false) {
					_, _ = fmt.Fprintf(w, `{"access_token":%q,"refresh_token":"synthetic-renewal","expires_in":3600,"scope":null}`, token)
					return
				}
				if omitRenewedScopes.Swap(false) {
					_, _ = fmt.Fprintf(w, `{"access_token":%q,"refresh_token":"synthetic-renewal","expires_in":3600}`, token)
					return
				}
			}
			_, _ = fmt.Fprintf(w, `{"access_token":%q,"refresh_token":"synthetic-renewal","expires_in":3600,"scope":%q}`, token, scope)
		case "/api/v4/user":
			accountCalls.Add(1)
			if expireDuringAccountCheck.Swap(false) {
				time.Sleep(1100 * time.Millisecond)
			}
			account := accountID.Load()
			if wrongAccountCheck {
				account = 43
			}
			_, _ = fmt.Fprintf(w, `{"id":%d,"name":"Fixture account"}`, account)
		case "/api/v4/projects":
			pageCalls.Add(1)
			page, err := strconv.ParseInt(r.URL.Query().Get("page"), 10, 64)
			if err != nil || page < 1 || page > 2 {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if page == 1 {
				w.Header().Set("X-Next-Page", "2")
				if removeSourcePermission.Swap(false) {
					if _, err := db.Exec(r.Context(), `DELETE FROM authorization_scoped_grants WHERE role_id=3823 AND member_id=19`); err != nil {
						t.Errorf("remove source grant: %v", err)
						w.WriteHeader(http.StatusInternalServerError)
						return
					}
				}
				if revokeBetweenPages.Swap(false) {
					_, err := db.Exec(r.Context(), `
						UPDATE mcp_oauth_grants SET revoked_at=clock_timestamp()
						WHERE grant_id=(SELECT grant_id FROM mcp_oauth_credentials WHERE credential_hash=$1)`,
						oauthflow.HashState(reader))
					if err != nil {
						t.Errorf("revoke synthetic grant: %v", err)
						w.WriteHeader(http.StatusInternalServerError)
						return
					}
				}
			}
			path := fmt.Sprintf("sample/repository-%d", page)
			repository := origin + "/" + path
			projects := []gitlaboauth.Project{{
				ID: page, Name: fmt.Sprintf("Fixture repository %d", page), PathWithNS: path,
				WebURL: repository, HTTPURLToRepo: repository + ".git", DefaultBranch: "main",
			}}
			if oversizedInventory.Load() {
				projects = make([]gitlaboauth.Project, 100)
				for i := range projects {
					id := 1000*page + int64(i)
					path := fmt.Sprintf("sample/%srepo-%d", strings.Repeat("nested/", 20), id)
					url := origin + "/" + path
					projects[i] = gitlaboauth.Project{
						ID: id, Name: strings.Repeat("large repository ", 10), PathWithNS: path,
						WebURL: url, HTTPURLToRepo: url + ".git", DefaultBranch: "main",
					}
				}
			}
			if err := json.NewEncoder(w).Encode(projects); err != nil {
				t.Errorf("send synthetic repository response: %v", err)
			}
		default:
			t.Errorf("unexpected GitLab request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	origin = "http://" + mock.Listener.Addr().String()
	mock.Start()
	t.Cleanup(mock.Close)
	provider, err := gitlabprovider.New(gitlabprovider.Config{
		AllowPlaintext: true, ClientID: "synthetic-client", ClientSecret: "synthetic-client-secret",
		RedirectURI: "https://api.example.test/callback", BaseURL: origin,
	})
	require.NoError(t, err)
	spare, configured := providers["gitlab"]
	providers["gitlab"] = provider
	t.Cleanup(func() {
		if configured {
			providers["gitlab"] = spare
		} else {
			delete(providers, "gitlab")
		}
	})

	owner := credentialssvc.CredentialOwner{Kind: credentialssvc.CredentialOwnerKindOrganizationGitLab, OrgSlug: "first"}
	created, err := credentials.CreateOrganizationGitLabConnection(ctx, credentialssvc.CreateOrganizationGitLabConnectionParams{OrganizationSlug: "first", Provider: "gitlab"})
	require.NoError(t, err)
	credential := created.Credential.Slug
	t.Cleanup(func() {
		cleanup := context.WithoutCancel(ctx)
		_, err := db.Exec(cleanup, `DELETE FROM organization_gitlab_connections WHERE organization_id=10;
			DELETE FROM authorization_scoped_grants WHERE role_id=3822;
			DELETE FROM roles WHERE id=3822;`)
		require.NoError(t, err)
		_, err = db.Exec(cleanup, `DELETE FROM credentials WHERE organization_id=10 AND slug=$1`, credential)
		require.NoError(t, err)
	})
	install, err := credentials.StartOAuthInstall(ctx, credentialssvc.StartOAuthInstallParams{Owner: owner, Provider: "gitlab", Intent: credentialssvc.OAuthInstallIntentCreate})
	require.NoError(t, err)
	completed, err := credentials.CompleteOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{Provider: "gitlab", State: install.State, Code: "synthetic-code"})
	require.NoError(t, err)
	credential = completed.Credential.Slug

	requireMCPErrorCode(t, modern(reader, tool, "{}", http.StatusOK), "AUTH_FORBIDDEN")
	require.Zero(t, pageCalls.Load())
	_, err = db.Exec(ctx, `
		INSERT INTO roles (id,organization_id,name,slug) VALUES (3822,10,'GitLab repository reader','gitlab-repository-reader');
		INSERT INTO permissions (resource,action) VALUES ('datasources','read') ON CONFLICT DO NOTHING;
		INSERT INTO role_permissions (role_id,permission_id) SELECT 3822,id FROM permissions WHERE resource='datasources' AND action='read';
		INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
			VALUES (10,19,NULL,3822,'organization','organizations',10),(10,NULL,15,3822,'organization','organizations',10);`)
	require.NoError(t, err)
	delete(providers, "gitlab")
	requireMCPErrorCode(t, modern(reader, tool, "{}", http.StatusOK), "MCP_CAPABILITY_UNAVAILABLE")
	providers["gitlab"] = provider
	expected := request(t, http.MethodGet, path, nativeKey, "", http.StatusOK)
	require.Contains(t, expected, "Fixture repository 2")
	require.NotContains(t, expected, access)
	require.JSONEq(t, expected, request(t, http.MethodGet, path, reader, "", http.StatusOK))
	require.JSONEq(t, expected, mcpStructuredResult(t, modern(reader, tool, "{}", http.StatusOK)))
	require.JSONEq(t, expected, mcpStructuredResult(t, legacy(machine, tool, "{}", http.StatusOK)))
	requireMCPErrorCode(t, modern(reader, tool, `{"path":{"slug":"second"}}`, http.StatusOK), "VALIDATION_FAILED")

	oversizedInventory.Store(true)
	large := modern(reader, tool, "{}", http.StatusOK)
	requireMCPErrorCode(t, large, "MCP_RESULT_TOO_LARGE")
	require.Contains(t, large, "authorized Core REST GitLab repository list")
	oversizedInventory.Store(false)

	const readStoredToken = `SELECT encrypted_token_set FROM credential_oauth_grants
		WHERE credential_id=(SELECT id FROM credentials WHERE organization_id=10 AND slug=$1)`
	_, err = db.Exec(ctx, `UPDATE credential_oauth_grants SET access_token_expires_at=NULL
		WHERE credential_id=(SELECT id FROM credentials WHERE organization_id=10 AND slug=$1)`, credential)
	require.NoError(t, err)
	require.JSONEq(t, expected, mcpStructuredResult(t, modern(reader, tool, "{}", http.StatusOK)))

	_, err = db.Exec(ctx, `UPDATE credential_oauth_grants SET access_token_expires_at=clock_timestamp()-interval '1 minute'
		WHERE credential_id=(SELECT id FROM credentials WHERE organization_id=10 AND slug=$1)`, credential)
	require.NoError(t, err)
	var before, after []byte
	require.NoError(t, db.QueryRow(ctx, readStoredToken, credential).Scan(&before))
	pagesBeforeRenewal := pageCalls.Load()
	requireMCPErrorCode(t, modern(reader, tool, "{}", http.StatusOK), "GITLAB_REPOSITORY_GRANT_EXPIRED")
	require.Zero(t, refreshes.Load(), "delegated discovery must not rotate a shared grant")
	require.Equal(t, pagesBeforeRenewal, pageCalls.Load())

	wrongRenewal.Store(true)
	_, err = credentials.ResolveRuntimeCredential(ctx, credentialssvc.ResolveRuntimeCredentialParams{Owner: owner})
	require.ErrorIs(t, err, gitlaboauth.ErrAccountChanged)
	require.NoError(t, db.QueryRow(ctx, readStoredToken, credential).Scan(&after))
	require.Equal(t, before, after, "native credential resolution must preserve the bound account")
	require.Contains(t, request(t, http.MethodGet, path, nativeKey, "", http.StatusUnprocessableEntity), "DATA_SOURCE_UNAVAILABLE")
	require.NoError(t, db.QueryRow(ctx, readStoredToken, credential).Scan(&after))
	require.Equal(t, before, after, "a token from a different account must not replace the active grant")
	require.Equal(t, pagesBeforeRenewal, pageCalls.Load())
	wrongRenewal.Store(false)
	require.JSONEq(t, expected, request(t, http.MethodGet, path, nativeKey, "", http.StatusOK))
	require.JSONEq(t, expected, mcpStructuredResult(t, modern(reader, tool, "{}", http.StatusOK)))
	require.EqualValues(t, 3, refreshes.Load())

	t.Run("shared renewal requires explicit organization change authority", func(t *testing.T) {
		const refreshTool = "refresh_organization_gitlab_connection"
		const refreshPath = "/organizations/first/gitlab-connection/refresh"
		baseline := refreshes.Load()
		requireMCPErrorCode(t, modern(writer, refreshTool, "{}", http.StatusOK), "AUTH_FORBIDDEN")
		requireMCPErrorCode(t, legacy(machine, refreshTool, "{}", http.StatusOK), "AUTH_FORBIDDEN")
		request(t, http.MethodPost, refreshPath, writer, "", http.StatusForbidden)
		require.Equal(t, baseline, refreshes.Load())
		_, err := db.Exec(ctx, `
INSERT INTO permissions (resource,action) VALUES ('organizations','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 3822,id FROM permissions WHERE (resource,action)=('organizations','update');`)
		require.NoError(t, err)
		_, err = db.Exec(ctx, `UPDATE credential_oauth_grants SET access_token_expires_at=clock_timestamp()-interval '1 minute'
WHERE credential_id=(SELECT id FROM credentials WHERE organization_id=10 AND slug=$1)`, credential)
		require.NoError(t, err)
		requireMCPErrorCode(t, modern(reader, refreshTool, "{}", http.StatusOK), "AUTH_FORBIDDEN")
		requireMCPErrorCode(t, modern(reader, tool, "{}", http.StatusOK), "GITLAB_REPOSITORY_GRANT_EXPIRED")
		delete(providers, "gitlab")
		requireMCPErrorCode(t, modern(writer, refreshTool, "{}", http.StatusOK), "MCP_CAPABILITY_UNAVAILABLE")
		providers["gitlab"] = provider
		require.Equal(t, baseline, refreshes.Load())
		for _, result := range []string{
			mcpStructuredResult(t, modern(writer, refreshTool, "{}", http.StatusOK)),
			mcpStructuredResult(t, legacy(machine, refreshTool, "{}", http.StatusOK)),
			request(t, http.MethodPost, refreshPath, writer, "", http.StatusOK),
		} {
			require.Contains(t, result, `"provider":"gitlab"`)
			require.Contains(t, result, `"status":"active"`)
			require.Contains(t, result, `"id":"42"`)
			require.NotContains(t, result, access)
			require.NotContains(t, result, "synthetic-renewal")
		}
		require.Equal(t, baseline+3, refreshes.Load())
		require.JSONEq(t, expected, mcpStructuredResult(t, modern(reader, tool, "{}", http.StatusOK)))
	})

	accountID.Store(43)
	baseline := pageCalls.Load()
	rejected := modern(reader, tool, "{}", http.StatusOK)
	require.Contains(t, rejected, `"isError":true`)
	require.Equal(t, baseline, pageCalls.Load(), "wrong account must never receive a repository request")
	accountID.Store(42)

	otherIssuer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("stored credentials reached a different GitLab issuer")
		w.WriteHeader(http.StatusBadRequest)
	}))
	t.Cleanup(otherIssuer.Close)
	different, err := gitlabprovider.New(gitlabprovider.Config{
		AllowPlaintext: true, ClientID: "synthetic-client", ClientSecret: "synthetic-client-secret",
		RedirectURI: "https://api.example.test/callback", BaseURL: otherIssuer.URL,
	})
	require.NoError(t, err)
	providers["gitlab"] = different
	require.Contains(t, request(t, http.MethodGet, path, nativeKey, "", http.StatusUnauthorized), "GITLAB_OAUTH_DESTINATION_CHANGED")
	rejected = modern(reader, tool, "{}", http.StatusOK)
	require.Contains(t, rejected, `"isError":true`)
	require.Equal(t, baseline, pageCalls.Load())
	providers["gitlab"] = provider

	t.Run("saved source uses exact authority and provider binding", func(t *testing.T) {
		const sourceTool = "list_data_source_provider_repositories"
		const sourceArgs = `{"path":{"ds_slug":"gitlab-repo-source"}}`
		const sourcePath = "/organizations/first/data-sources/gitlab-repo-source/provider-repositories"
		const gitHubArgs = `{"path":{"ds_slug":"github-repo-source"}}`
		const gitHubPath = "/organizations/first/data-sources/github-repo-source/provider-repositories"
		_, err := db.Exec(t.Context(), `
INSERT INTO data_sources(id,organization_id,credential_id,name,slug,type,is_active,config,organization_gitlab_connection_id)
SELECT 3823,10,credential_id,'Saved GitLab','gitlab-repo-source','gitlab',true,'{}',id
FROM organization_gitlab_connections WHERE organization_id=10;
WITH credential AS (
    INSERT INTO credentials(organization_id,slug,kind,status,credential_type)
    VALUES (10,'github-repo-source-static','static_secret','active','git') RETURNING id
)
INSERT INTO data_sources(id,organization_id,credential_id,name,slug,type,is_active,config)
SELECT 3824,10,id,'Saved GitHub','github-repo-source','github',true,'{}' FROM credential;
WITH installation AS (
    INSERT INTO github_app_installations(organization_id,installation_id,account_id,account_login,account_type,repository_selection)
    VALUES (10,3824,3825,'synthetic','Organization','selected') RETURNING id
)
INSERT INTO github_app_repositories(organization_id,installation_id,repository_id,full_name,owner_login,name)
SELECT 10,id,3826,'synthetic/saved-binding','synthetic','saved-binding' FROM installation;`)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(t.Context()), `
DELETE FROM authorization_scoped_grants WHERE role_id=3823;
DELETE FROM roles WHERE id=3823;
DELETE FROM data_sources WHERE id IN (3823,3824);
DELETE FROM credentials WHERE organization_id=10 AND slug='github-repo-source-static';
DELETE FROM github_app_repositories WHERE organization_id=10 AND repository_id=3826;
DELETE FROM github_app_installations WHERE organization_id=10 AND installation_id=3824;`)
			require.NoError(t, err)
		})
		before := pageCalls.Load()
		requireMCPErrorCode(t, modern(writer, sourceTool, sourceArgs, http.StatusOK), "AUTH_FORBIDDEN")
		require.Equal(t, before, pageCalls.Load())
		_, err = db.Exec(t.Context(), `
INSERT INTO roles(id,organization_id,name,slug) VALUES (3823,10,'Repository source editor','repository-source-editor');
INSERT INTO permissions(resource,action) VALUES ('datasources','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions(role_id,permission_id) SELECT 3823,id FROM permissions WHERE resource='datasources' AND action='update';
INSERT INTO authorization_scoped_grants(organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,3823,'resource','datasources',3823),(10,NULL,15,3823,'resource','datasources',3823),
       (10,19,NULL,3823,'resource','datasources',3824),(10,NULL,15,3823,'resource','datasources',3824);`)
		require.NoError(t, err)
		admission.afterWriteCheck = func(context.Context) error { return admissionsvc.ErrAdmissionDenied }
		t.Cleanup(func() { admission.afterWriteCheck = nil })
		requireMCPErrorCode(t, modern(reader, sourceTool, sourceArgs, http.StatusOK), "AUTH_FORBIDDEN")
		require.JSONEq(t, expected, request(t, http.MethodGet, sourcePath, nativeKey, "", http.StatusOK))
		require.JSONEq(t, expected, request(t, http.MethodGet, sourcePath, writer, "", http.StatusOK))
		require.JSONEq(t, expected, mcpStructuredResult(t, modern(writer, sourceTool, sourceArgs, http.StatusOK)))
		require.JSONEq(t, expected, mcpStructuredResult(t, legacy(machine, sourceTool, sourceArgs, http.StatusOK)))
		before = pageCalls.Load()
		gitHub := request(t, http.MethodGet, gitHubPath, nativeKey, "", http.StatusOK)
		require.Contains(t, gitHub, "synthetic/saved-binding")
		delete(providers, "gitlab")
		requireMCPErrorCode(t, modern(writer, sourceTool, sourceArgs, http.StatusOK), "MCP_CAPABILITY_UNAVAILABLE")
		require.JSONEq(t, gitHub, mcpStructuredResult(t, modern(writer, sourceTool, gitHubArgs, http.StatusOK)))
		providers["gitlab"] = provider
		require.Equal(t, before, pageCalls.Load())
		removeSourcePermission.Store(true)
		denied := modern(writer, sourceTool, sourceArgs, http.StatusOK)
		requireMCPErrorCode(t, denied, "AUTH_FORBIDDEN")
		require.NotContains(t, denied, "Fixture repository")
		require.Equal(t, before+1, pageCalls.Load())
	})
	t.Run("refresh verifies a saved GitLab grant and live delegation", func(t *testing.T) {
		const refreshTool = "refresh_data_source_provider_grant"
		const refreshArgs = `{"path":{"ds_slug":"gitlab-refresh-fixture"}}`
		const refreshPath = "/organizations/first/data-sources/gitlab-refresh-fixture/provider-grant/refresh"
		ctx := t.Context()
		setup, err := connector.NewRegistry([]string{"gitlab"}, nil)
		require.NoError(t, err)
		server.WithConnectorRegistry(setup)
		t.Cleanup(func() { server.WithConnectorRegistry(nil) })
		_, err = db.Exec(ctx, `
INSERT INTO credentials (id,organization_id,slug,kind,status,credential_type,encrypted_payload)
VALUES (3830,10,'gitlab-refresh-placeholder','static_secret','active','connection',decode('66616b65','hex'));
INSERT INTO data_sources (id,organization_id,credential_id,name,slug,type,config,is_active,read_only)
VALUES (3830,10,3830,'GitLab refresh fixture','gitlab-refresh-fixture','gitlab','{"repository":{"id":"42","full_name":"sample/repository"}}',true,true);
INSERT INTO roles (id,organization_id,name,slug) VALUES (3830,10,'GitLab grant refresher','gitlab-grant-refresher');
INSERT INTO permissions (resource,action) VALUES ('datasources','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 3830,id FROM permissions WHERE (resource,action)=('datasources','update');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,3830,'resource','datasources',3830),(10,NULL,15,3830,'resource','datasources',3830);
`)
		require.NoError(t, err)
		owner := credentialssvc.CredentialOwner{Kind: credentialssvc.CredentialOwnerKindDataSource, OrgSlug: "first", DataSourceSlug: "gitlab-refresh-fixture"}
		var fixtureGrants []string
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(ctx), `DELETE FROM authorization_scoped_grants WHERE role_id=3830;
DELETE FROM roles WHERE id=3830; DELETE FROM data_sources WHERE id=3830;`)
			require.NoError(t, err)
			_, err = db.Exec(context.WithoutCancel(ctx), `DELETE FROM credentials WHERE organization_id=10 AND (slug=ANY($1::text[]) OR id=3830)`, fixtureGrants)
			require.NoError(t, err)
		})
		connect := func() string {
			t.Helper()
			install, err := credentials.StartOAuthInstall(ctx, credentialssvc.StartOAuthInstallParams{Owner: owner, Provider: "gitlab", Intent: credentialssvc.OAuthInstallIntentRotate})
			require.NoError(t, err)
			completed, err := credentials.CompleteOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{Provider: "gitlab", State: install.State, Code: "synthetic-code"})
			require.NoError(t, err)
			fixtureGrant := completed.Credential.Slug.String()
			fixtureGrants = append(fixtureGrants, fixtureGrant)
			return fixtureGrant
		}
		fixtureGrant := connect()
		baseline := refreshes.Load()
		requireMCPErrorCode(t, modern(reader, refreshTool, refreshArgs, http.StatusOK), "AUTH_FORBIDDEN")
		require.Equal(t, baseline, refreshes.Load())
		for _, raw := range []string{
			request(t, http.MethodPost, refreshPath, writer, "", http.StatusOK),
			mcpStructuredResult(t, modern(writer, refreshTool, refreshArgs, http.StatusOK)),
			mcpStructuredResult(t, legacy(machine, refreshTool, refreshArgs, http.StatusOK)),
		} {
			require.Contains(t, raw, `"provider":"gitlab"`)
			require.Contains(t, raw, `"status":"active"`)
			require.Contains(t, raw, `"id":"42"`)
			require.NotContains(t, raw, fixtureGrant)
			require.NotContains(t, raw, access)
			require.NotContains(t, raw, "synthetic-renewal")
		}
		require.Equal(t, baseline+3, refreshes.Load())
		omitRenewedScopes.Store(true)
		kept := mcpStructuredResult(t, modern(writer, refreshTool, refreshArgs, http.StatusOK))
		require.Contains(t, kept, `"read_repository"`)
		assertBlocked := func(credential string) {
			t.Helper()
			var status, code string
			var payload []byte
			var active bool
			require.NoError(t, db.QueryRow(ctx, `SELECT c.status,c.failure_code,g.encrypted_token_set,ds.is_active
FROM credentials c JOIN credential_oauth_grants g ON g.credential_id=c.id JOIN data_sources ds ON ds.credential_id=c.id
WHERE c.organization_id=10 AND c.slug=$1`, credential).Scan(&status, &code, &payload, &active))
			require.Equal(t, "revoked", status)
			require.Equal(t, "GITLAB_GRANT_RECONNECT_REQUIRED", code)
			require.Empty(t, payload)
			require.False(t, active)
		}
		wrongRenewal.Store(true)
		requireMCPErrorCode(t, modern(writer, refreshTool, refreshArgs, http.StatusOK), "GITLAB_GRANT_RECONNECT_REQUIRED")
		wrongRenewal.Store(false)
		assertBlocked(fixtureGrant)

		fixtureGrant = connect()
		widenRenewedScopes.Store(true)
		requireMCPErrorCode(t, modern(writer, refreshTool, refreshArgs, http.StatusOK), "GITLAB_GRANT_RECONNECT_REQUIRED")
		assertBlocked(fixtureGrant)

		for _, invalidScope := range []*atomic.Bool{&emptyRenewedScopes, &nullRenewedScopes} {
			omitInitialScopes.Store(true)
			fixtureGrant = connect()
			omitRenewedScopes.Store(true)
			require.Contains(t, mcpStructuredResult(t, modern(writer, refreshTool, refreshArgs, http.StatusOK)), `"status":"active"`)
			invalidScope.Store(true)
			requireMCPErrorCode(t, modern(writer, refreshTool, refreshArgs, http.StatusOK), "GITLAB_GRANT_RECONNECT_REQUIRED")
			assertBlocked(fixtureGrant)
		}

		for _, invalidResponse := range []*atomic.Bool{
			&malformedRenewal, &missingRenewalToken, &truncatedRenewal, &oversizedRenewal, &junkAfterRenewal, &expireDuringAccountCheck,
		} {
			fixtureGrant = connect()
			invalidResponse.Store(true)
			requireMCPErrorCode(t, modern(writer, refreshTool, refreshArgs, http.StatusOK), "GITLAB_GRANT_RECONNECT_REQUIRED")
			assertBlocked(fixtureGrant)
		}

		fixtureGrant = connect()
		accounts := accountCalls.Load()
		changeRefreshSource.Store(true)
		requireMCPErrorCode(t, modern(writer, refreshTool, refreshArgs, http.StatusOK), "AUTH_FORBIDDEN")
		require.Equal(t, accounts, accountCalls.Load())
		assertBlocked(fixtureGrant)

		fixtureGrant = connect()
		accounts = accountCalls.Load()
		revokeDuringRefresh.Store(true)
		requireMCPErrorCode(t, modern(writer, refreshTool, refreshArgs, http.StatusOK), "AUTH_FORBIDDEN")
		require.Equal(t, accounts, accountCalls.Load())
		assertBlocked(fixtureGrant)
	})

	baseline = pageCalls.Load()

	revokeBetweenPages.Store(true)
	rejected = modern(reader, tool, "{}", http.StatusOK)
	requireMCPErrorCode(t, rejected, "AUTH_FORBIDDEN")
	require.NotContains(t, rejected, "Fixture repository")
	require.Equal(t, baseline+1, pageCalls.Load(), "revocation must stop the next provider page")

	t.Run("unverified shared renewal requires reconnect", func(t *testing.T) {
		const refreshTool = "refresh_organization_gitlab_connection"
		baseline := refreshes.Load()
		wrongRenewal.Store(true)
		defer wrongRenewal.Store(false)
		requireMCPErrorCode(t, legacy(machine, refreshTool, "{}", http.StatusOK), "GITLAB_GRANT_RECONNECT_REQUIRED")
		require.Equal(t, baseline+1, refreshes.Load())
		var status, code string
		var encrypted []byte
		require.NoError(t, db.QueryRow(ctx, `SELECT c.status,c.failure_code,g.encrypted_token_set
FROM credentials c JOIN credential_oauth_grants g ON g.credential_id=c.id
JOIN organization_gitlab_connections con ON con.credential_id=c.id AND con.organization_id=c.organization_id
WHERE c.organization_id=10 AND c.slug=$1`, credential).Scan(&status, &code, &encrypted))
		require.Equal(t, "revoked", status)
		require.Equal(t, "GITLAB_GRANT_RECONNECT_REQUIRED", code)
		require.Empty(t, encrypted)
		pages := pageCalls.Load()
		requireMCPErrorCode(t, legacy(machine, tool, "{}", http.StatusOK), "PROVIDER_GRANT_REVOKED")
		require.Equal(t, pages, pageCalls.Load())
	})

	t.Run("native shared renewal quarantines an unreadable successful response", func(t *testing.T) {
		ctx := t.Context()
		owner := credentialssvc.CredentialOwner{Kind: credentialssvc.CredentialOwnerKindOrganizationGitLab, OrgSlug: "second"}
		created, err := credentials.CreateOrganizationGitLabConnection(ctx, credentialssvc.CreateOrganizationGitLabConnectionParams{OrganizationSlug: owner.OrgSlug, Provider: "gitlab"})
		require.NoError(t, err)
		t.Cleanup(func() {
			cleanup := context.WithoutCancel(ctx)
			_, err := db.Exec(cleanup, `DELETE FROM organization_gitlab_connections WHERE organization_id=20`)
			require.NoError(t, err)
			_, err = db.Exec(cleanup, `DELETE FROM credentials WHERE organization_id=20 AND slug=$1`, created.Credential.Slug)
			require.NoError(t, err)
		})
		install, err := credentials.StartOAuthInstall(ctx, credentialssvc.StartOAuthInstallParams{Owner: owner, Provider: "gitlab", Intent: credentialssvc.OAuthInstallIntentCreate})
		require.NoError(t, err)
		_, err = credentials.CompleteOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{Provider: "gitlab", State: install.State, Code: "synthetic-code"})
		require.NoError(t, err)
		baseline, accounts := refreshes.Load(), accountCalls.Load()
		redirectRenewal.Store(true)
		_, err = credentials.Refresh(ctx, credentialssvc.RefreshGrantParams{Owner: owner})
		require.Error(t, err)
		require.NotErrorIs(t, err, credentialssvc.ErrGitLabGrantReconnectRequired)
		require.Equal(t, baseline+1, refreshes.Load())
		require.Equal(t, accounts, accountCalls.Load())
		_, err = credentials.ListOrganizationGitLabRepositories(ctx, owner.OrgSlug)
		require.NoError(t, err)
		malformedRenewal.Store(true)
		_, err = credentials.Refresh(ctx, credentialssvc.RefreshGrantParams{Owner: owner})
		require.ErrorIs(t, err, credentialssvc.ErrGitLabGrantReconnectRequired)
		require.Equal(t, baseline+2, refreshes.Load())
		_, err = credentials.ListOrganizationGitLabRepositories(ctx, owner.OrgSlug)
		require.ErrorIs(t, err, credentialssvc.ErrProviderGrantRevoked)
	})

	t.Run("legacy unbound credential requires reconnect", func(t *testing.T) {
		ctx := t.Context()
		owner := credentialssvc.CredentialOwner{Kind: credentialssvc.CredentialOwnerKindOrganizationGitLab, OrgSlug: "second"}
		created, err := credentials.CreateOrganizationGitLabConnection(ctx, credentialssvc.CreateOrganizationGitLabConnectionParams{OrganizationSlug: owner.OrgSlug, Provider: "gitlab"})
		require.NoError(t, err)
		credential := created.Credential.Slug
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(ctx), `DELETE FROM organization_gitlab_connections WHERE organization_id=20;`)
			require.NoError(t, err)
			_, err = db.Exec(context.WithoutCancel(ctx), `DELETE FROM credentials WHERE organization_id=20 AND slug=$1`, credential)
			require.NoError(t, err)
		})
		providers["gitlab"] = issuerlessGitLabFixture{Adapter: provider}
		t.Cleanup(func() { providers["gitlab"] = provider })
		install, err := credentials.StartOAuthInstall(ctx, credentialssvc.StartOAuthInstallParams{Owner: owner, Provider: "gitlab", Intent: credentialssvc.OAuthInstallIntentCreate})
		require.NoError(t, err)
		completed, err := credentials.CompleteOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{Provider: "gitlab", State: install.State, Code: "synthetic-code"})
		require.NoError(t, err)
		credential = completed.Credential.Slug
		providers["gitlab"] = different
		_, err = credentials.ListOrganizationGitLabRepositories(ctx, owner.OrgSlug)
		require.ErrorIs(t, err, credentialssvc.ErrGitLabRepositoryGrantUnverified)
		_, err = db.Exec(ctx, `UPDATE credential_oauth_grants SET access_token_expires_at=clock_timestamp()-interval '1 minute'
WHERE credential_id=(SELECT id FROM credentials WHERE organization_id=20 AND slug=$1)`, credential)
		require.NoError(t, err)
		_, err = credentials.ResolveRuntimeCredential(ctx, credentialssvc.ResolveRuntimeCredentialParams{Owner: owner})
		require.ErrorIs(t, err, credentialssvc.ErrGitLabRepositoryGrantUnverified)
	})
}
