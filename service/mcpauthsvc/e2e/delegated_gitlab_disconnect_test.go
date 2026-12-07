package e2e

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
)

type gitLabDisconnectProvider struct {
	revocations atomic.Int32
}

func (*gitLabDisconnectProvider) OAuthScopePlan() credentialssvc.OAuthScopePlan {
	return credentialssvc.OAuthScopePlan{Required: []string{"read_user", "read_api", "read_repository"}}
}

func (*gitLabDisconnectProvider) AuthorizationURL(context.Context, credentialssvc.AuthorizationURLParams) (string, error) {
	return "https://gitlab.example.test/oauth/authorize", nil
}

func (*gitLabDisconnectProvider) ExchangeCode(_ context.Context, req credentialssvc.ExchangeCodeParams) (credentialssvc.OAuthTokenSet, error) {
	return credentialssvc.OAuthTokenSet{
		AccessToken: "synthetic-gitlab-access-" + req.Code, RefreshToken: "synthetic-gitlab-refresh",
		ExpiresAt: time.Now().Add(time.Hour), Scopes: []string{"read_user", "read_api", "read_repository"},
		Account: credentialssvc.ProviderAccount{ID: "fixture"},
	}, nil
}

func (*gitLabDisconnectProvider) Refresh(context.Context, credentialssvc.RefreshParams) (credentialssvc.OAuthTokenSet, error) {
	return credentialssvc.OAuthTokenSet{}, xerror.Unexpected().Detail("unexpected GitLab refresh")
}

func (p *gitLabDisconnectProvider) Revoke(ctx context.Context, req credentialssvc.RevokeProviderGrantParams) error {
	if err := providercall.CheckDispatch(ctx); err != nil {
		return err
	}
	if req.AccessToken != "synthetic-gitlab-access-first" {
		return xerror.Unexpected().Detail("attempted to revoke a different synthetic GitLab grant")
	}
	p.revocations.Add(1)
	return nil
}

func checkGitLabDisconnect(t *testing.T, db *pgxpool.Pool, credentials credentialssvc.Service, providers credentialssvc.ProviderRegistry,
	reader, writer, machine string, request func(*testing.T, string, string, string, string, int) string, modern, legacy mcpFixtureCall,
) {
	t.Helper()
	ctx := t.Context()
	const tool = "disconnect_organization_gitlab_connection"
	const path = "/organizations/first/gitlab-connection"
	provider := &gitLabDisconnectProvider{}
	previous, hadProvider := providers["gitlab"]
	providers["gitlab"] = provider
	t.Cleanup(func() {
		if hadProvider {
			providers["gitlab"] = previous
		} else {
			delete(providers, "gitlab")
		}
	})
	exec := func(statement string, args ...any) {
		t.Helper()
		_, err := db.Exec(ctx, statement, args...)
		require.NoError(t, err)
	}
	for _, fixture := range []struct {
		id  int
		org slug.Slug
	}{{10, "first"}, {20, "second"}} {
		id, org := fixture.id, fixture.org
		owner := credentialssvc.CredentialOwner{Kind: credentialssvc.CredentialOwnerKindOrganizationGitLab, OrgSlug: org}
		connection, err := credentials.CreateOrganizationGitLabConnection(ctx, credentialssvc.CreateOrganizationGitLabConnectionParams{OrganizationSlug: org, Provider: "gitlab"})
		require.NoError(t, err)
		install, err := credentials.StartOAuthInstall(ctx, credentialssvc.StartOAuthInstallParams{Owner: owner, Provider: "gitlab", Intent: credentialssvc.OAuthInstallIntentCreate})
		require.NoError(t, err)
		_, err = credentials.CompleteOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{Provider: "gitlab", State: install.State, Code: org.String()})
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(ctx), `DELETE FROM data_sources WHERE organization_id=$1 AND slug='gitlab-disconnect-source'`, id)
			require.NoError(t, err)
			_, err = db.Exec(context.WithoutCancel(ctx), `DELETE FROM organization_gitlab_connections WHERE organization_id=$1`, id)
			require.NoError(t, err)
			_, err = db.Exec(context.WithoutCancel(ctx), `DELETE FROM credentials WHERE organization_id=$1 AND slug=$2`, id, connection.Credential.Slug)
			require.NoError(t, err)
		})
		exec(`INSERT INTO data_sources(organization_id,credential_id,name,slug,type,is_active,config,organization_gitlab_connection_id)
			SELECT organization_id,credential_id,'GitLab disconnect fixture','gitlab-disconnect-source','gitlab',true,
			  '{"repository":{"id":"42","name":"fixture","full_name":"synthetic/fixture","web_url":"https://gitlab.example.test/synthetic/fixture"}}',id
			FROM organization_gitlab_connections WHERE organization_id=$1`, id)
	}
	exec(`INSERT INTO roles (id,organization_id,name,slug) VALUES (3821,10,'GitLab connection writer','gitlab-disconnect-writer');
		INSERT INTO permissions (resource,action) VALUES ('organizations','update') ON CONFLICT DO NOTHING;
		INSERT INTO role_permissions (role_id,permission_id) SELECT 3821,id FROM permissions WHERE resource='organizations' AND action='update';`)
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(ctx), `
			DROP TRIGGER IF EXISTS fixture_gitlab_disconnect_lose_authority ON credentials;
			DROP FUNCTION IF EXISTS fixture_gitlab_disconnect_lose_authority();
			DELETE FROM authorization_scoped_grants WHERE role_id=3821;
			DELETE FROM roles WHERE id=3821;
			DELETE FROM events WHERE entity_slug IN ('first','second') AND metadata->>'owner_kind'='organization_gitlab';`)
		require.NoError(t, err)
	})
	requireMCPErrorCode(t, modern(writer, tool, `{}`, http.StatusOK), "AUTH_FORBIDDEN")
	exec(`INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
		VALUES (10,19,NULL,3821,'organization','organizations',10),(10,NULL,15,3821,'organization','organizations',10)`)
	request(t, http.MethodDelete, path, reader, "", http.StatusForbidden)
	request(t, http.MethodDelete, path, machine, "", http.StatusForbidden)
	request(t, http.MethodDelete, "/organizations/second/gitlab-connection", writer, "", http.StatusUnauthorized)
	requireMCPErrorCode(t, modern(reader, tool, `{}`, http.StatusOK), "AUTH_FORBIDDEN")
	requireMCPErrorCode(t, modern(machine, tool, `{}`, http.StatusOK), "AUTH_FORBIDDEN")
	requireMCPErrorCode(t, modern(writer, tool, `{"path":{"slug":"second"}}`, http.StatusOK), "VALIDATION_FAILED")
	require.Zero(t, provider.revocations.Load())

	// Lose organization update authority in the same commit as the local revoke.
	exec(`CREATE FUNCTION fixture_gitlab_disconnect_lose_authority() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
		  IF NEW.status='revoked' AND OLD.status='active' AND NEW.organization_id=10 THEN
		    DELETE FROM authorization_scoped_grants WHERE role_id=3821 AND member_id=19;
		  END IF;
		  RETURN NEW;
		END $$;
		CREATE TRIGGER fixture_gitlab_disconnect_lose_authority AFTER UPDATE OF status ON credentials
		FOR EACH ROW EXECUTE FUNCTION fixture_gitlab_disconnect_lose_authority();`)
	result := mcpStructuredResult(t, legacy(writer, tool, `{}`, http.StatusOK))
	require.Contains(t, result, `"status":"revoked"`)
	require.NotContains(t, result, "synthetic-gitlab-access")
	require.NotContains(t, result, "failure_message")
	require.Zero(t, provider.revocations.Load())
	requireMCPErrorCode(t, modern(writer, tool, `{}`, http.StatusOK), "AUTH_FORBIDDEN")
	var localActive, foreignActive bool
	var status string
	var tokenBytes, matchingAudits int
	require.NoError(t, db.QueryRow(ctx, `SELECT c.status,octet_length(g.encrypted_token_set),ds.is_active
		FROM organization_gitlab_connections link JOIN credentials c ON c.id=link.credential_id
		JOIN credential_oauth_grants g ON g.credential_id=c.id
		JOIN data_sources ds ON ds.organization_gitlab_connection_id=link.id
		WHERE link.organization_id=10 AND ds.slug='gitlab-disconnect-source'`).Scan(&status, &tokenBytes, &localActive))
	require.Equal(t, "revoked", status)
	require.False(t, localActive)
	require.Zero(t, tokenBytes)
	require.NoError(t, db.QueryRow(ctx, `SELECT is_active FROM data_sources WHERE organization_id=20 AND slug='gitlab-disconnect-source'`).Scan(&foreignActive))
	require.True(t, foreignActive)
	require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM events WHERE organization_id=10 AND entity_slug='first'
		AND event_class='security_audit' AND actor_type='user' AND actor_slug='member'
		AND metadata->>'owner_kind'='organization_gitlab' AND metadata->>'outcome'='revoked_locally'`).Scan(&matchingAudits))
	require.Equal(t, 1, matchingAudits)

	exec(`DROP TRIGGER fixture_gitlab_disconnect_lose_authority ON credentials;
		INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
		VALUES (10,19,3821,'organization','organizations',10);`)
	require.JSONEq(t, result, mcpStructuredResult(t, modern(writer, tool, `{}`, http.StatusOK)))
	response := request(t, http.MethodDelete, path, writer, "", http.StatusOK)
	require.JSONEq(t, result, response)
	require.Zero(t, provider.revocations.Load())

	owner := credentialssvc.CredentialOwner{Kind: credentialssvc.CredentialOwnerKindOrganizationGitLab, OrgSlug: "first"}
	install, err := credentials.StartOAuthInstall(ctx, credentialssvc.StartOAuthInstallParams{
		Owner: owner, Provider: "gitlab", Intent: credentialssvc.OAuthInstallIntentRotate,
	})
	require.NoError(t, err)
	reconnected, err := credentials.CompleteOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{
		Provider: "gitlab", State: install.State, Code: "first",
	})
	require.NoError(t, err)
	// Remove this replacement after the source and connection pointing at it.
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(ctx), `DELETE FROM credentials WHERE organization_id=10 AND slug=$1`, reconnected.Credential.Slug)
		require.NoError(t, err)
	})
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(ctx), `DELETE FROM data_sources WHERE organization_id=10 AND slug='gitlab-disconnect-source';
			DELETE FROM organization_gitlab_connections WHERE organization_id=10;`)
		require.NoError(t, err)
	})
	result = mcpStructuredResult(t, modern(writer, tool, `{}`, http.StatusOK))
	require.Contains(t, result, `"status":"revoked"`)
	require.EqualValues(t, 1, provider.revocations.Load())
	require.JSONEq(t, result, mcpStructuredResult(t, legacy(writer, tool, `{}`, http.StatusOK)))
	require.EqualValues(t, 1, provider.revocations.Load())
}
