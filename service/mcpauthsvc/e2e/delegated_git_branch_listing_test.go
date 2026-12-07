package e2e

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/cgi" //nolint:gosec // Synthetic Git HTTP backend.
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/testutil/gitsshfixture"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
)

func checkDelegatedGitBranchListing(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, executor *datasourcessvc.GitBranchExecutor,
	request func(*testing.T, string, string, string, string, int) string, user, machine string, modern, compatibility mcpFixtureCall,
) {
	t.Helper()
	ctx := t.Context()
	local := stack.ServiceWithConfig(t, datasourcee2e.ServiceConfig{})
	availability, ok := local.(datasourcessvc.DelegatedGitBranchListing)
	require.True(t, ok)
	require.False(t, availability.SupportsDelegatedGitBranchListing())
	const source = "delegated-branch-list"
	const providerToken = "synthetic-git-branch-token"
	const route = "/organizations/first/data-sources/" + source + "/branches"
	const tool = "list_data_source_branches"
	const args = `{"path":{"ds_slug":"delegated-branch-list"}}`

	root := t.TempDir()
	repo := filepath.Join(root, "fixture.git")
	gitPath, err := exec.LookPath("git")
	require.NoError(t, err)
	require.NoError(t, os.Mkdir(repo, 0o700))
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.CommandContext(ctx, gitPath, args...)
		cmd.Dir, cmd.Env = repo, repostore.SanitizedGitEnv(os.Environ(), nil)
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", output)
	}
	runGit("init", "--initial-branch=main")
	runGit("-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit", "--allow-empty", "--no-gpg-sign", "-m", "seed fixture")
	runGit("branch", "release-fixture")
	backend := &cgi.Handler{
		Path: gitPath, Args: []string{"http-backend"},
		Env: []string{"GIT_PROJECT_ROOT=" + root, "GIT_HTTP_EXPORT_ALL=1", "REMOTE_USER=fixture"},
	}
	var revoke atomic.Bool
	var discoveries, followups atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		login, token, ok := r.BasicAuth()
		if !ok || login != "fixture" || token != providerToken {
			t.Error("unexpected Git provider authentication")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		switch r.URL.RequestURI() {
		case "/fixture.git/info/refs?service=git-upload-pack":
			discoveries.Add(1)
			if revoke.Load() {
				_, err := db.Exec(r.Context(), "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(machine))
				assert.NoError(t, err)
			}
		case "/fixture.git/git-upload-pack":
			followups.Add(1)
		default:
			t.Errorf("unexpected Git branch request %q", r.URL.RequestURI())
			w.WriteHeader(http.StatusNotFound)
			return
		}
		backend.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	previous := http.DefaultTransport
	http.DefaultTransport = server.Client().Transport
	t.Cleanup(func() { http.DefaultTransport = previous })

	credential, err := stack.Credentials.CreateStaticSecret(ctx, credentialssvc.CreateStaticSecretParams{
		Owner: credentialssvc.CredentialOwner{OrgSlug: "first", DataSourceSlug: source}, CredentialType: credentialssvc.StaticCredentialTypeGit,
		PlaintextJSON: []byte(`{"auth_type":"https","username":"fixture","token":"` + providerToken + `"}`),
	})
	require.NoError(t, err)
	_, err = db.Exec(ctx, `
INSERT INTO data_sources (organization_id,credential_id,name,slug,type,is_active,config)
SELECT 10,id,$2,$2,'git',true,jsonb_build_object('repo_url',$3::text,'allow_private_hosts',true)
FROM credentials WHERE organization_id=10 AND slug=$1;
INSERT INTO roles (organization_id,name,slug) VALUES (10,$2,$2);
INSERT INTO permissions (resource,action) VALUES ('datasources','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
WHERE r.organization_id=10 AND r.slug=$2 AND (p.resource,p.action)=('datasources','read');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10,actor.member_id,actor.api_key_id,r.id,'resource','datasources',ds.id
FROM roles r JOIN data_sources ds ON ds.organization_id=r.organization_id AND ds.slug=$2
CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
WHERE r.organization_id=10 AND r.slug=$2;`, pgx.QueryExecModeSimpleProtocol, credential.Slug, source, server.URL+"/fixture.git")
	require.NoError(t, err)

	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	dispatch := make(proposalDispatchFixture, 1)
	logger := slog.New(slog.DiscardHandler)
	control, err := executionbroker.New(stack.Txm, cipher, dispatch, 6*time.Second, nil, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	isolated, err := executionbroker.New(postgres.NewTransactionManager(proposalExecutorPool(t, db)), cipher, dispatch,
		6*time.Second, connector.NewConnector, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	*executor = control
	t.Cleanup(func() {
		*executor = nil
		require.NoError(t, control.Close())
		require.NoError(t, isolated.Close())
	})
	execute := func(request func() string) string {
		t.Helper()
		runCtx, cancel := context.WithTimeout(ctx, 7*time.Second)
		defer cancel()
		done := make(chan error, 1)
		go func() {
			select {
			case id := <-dispatch:
				if err := waitForFixtureExecution(runCtx, db, id.String()); err != nil {
					t.Errorf("wait for delegated branch request %s: %v", id, err)
					done <- err
					return
				}
				_, err := isolated.Process(runCtx, id)
				if err != nil {
					t.Errorf("process delegated branch request %s: %v", id, err)
				}
				done <- err
			case <-runCtx.Done():
				done <- runCtx.Err()
			}
		}()
		body := request()
		require.NoError(t, <-done)
		return body
	}

	require.Contains(t, modern(user, tool, `{"path":{"ds_slug":"unselected-source"}}`, http.StatusOK), "AUTH_FORBIDDEN")
	require.Contains(t, request(t, http.MethodGet, "/organizations/first/data-sources/unselected-source/branches", user, "", http.StatusForbidden), "AUTH_FORBIDDEN")
	require.Zero(t, discoveries.Load())
	for _, connector := range []string{"git", "github", "gitlab"} {
		_, err := db.Exec(ctx, "UPDATE data_sources SET type=$1 WHERE organization_id=10 AND slug=$2", connector, source)
		require.NoError(t, err)
		for _, principal := range []struct {
			token string
			call  mcpFixtureCall
		}{{user, modern}, {machine, compatibility}} {
			rest := execute(func() string { return request(t, http.MethodGet, route, principal.token, "", http.StatusOK) })
			mcp := mcpStructuredResult(t, execute(func() string { return principal.call(principal.token, tool, args, http.StatusOK) }))
			require.JSONEq(t, `{"branches":[{"name":"main","is_default":true},{"name":"release-fixture","is_default":false}]}`, rest)
			require.JSONEq(t, rest, mcp)
			require.NotContains(t, mcp, providerToken)
		}
	}
	before := followups.Load()
	revoke.Store(true)
	denied := execute(func() string { return compatibility(machine, tool, args, http.StatusOK) })
	require.Contains(t, denied, "AUTH_FORBIDDEN")
	require.NotContains(t, denied, "release-fixture")
	require.EqualValues(t, 13, discoveries.Load())
	require.Equal(t, before, followups.Load())

	ssh := gitsshfixture.Start(t)
	config, err := json.Marshal(map[string]any{"repo_url": ssh.URL, "allow_private_hosts": true})
	require.NoError(t, err)
	payload, err := json.Marshal(map[string]string{
		"auth_type": "ssh", "ssh_private_key": ssh.EncryptedKey, "ssh_passphrase": gitsshfixture.Passphrase,
		"ssh_known_hosts": ssh.KnownHosts,
	})
	require.NoError(t, err)
	replaced, err := stack.Credentials.CreateStaticSecret(ctx, credentialssvc.CreateStaticSecretParams{
		Owner: credentialssvc.CredentialOwner{OrgSlug: "first", DataSourceSlug: source}, CredentialType: credentialssvc.StaticCredentialTypeGit,
		PlaintextJSON: payload, Replace: true,
	})
	require.NoError(t, err)
	updated, err := db.Exec(ctx, `UPDATE data_sources ds SET type='git',config=$1::jsonb,is_active=true,credential_id=c.id
FROM credentials c WHERE ds.organization_id=10 AND ds.slug=$2 AND c.organization_id=ds.organization_id AND c.slug=$3`, config, source, replaced.Slug)
	require.NoError(t, err)
	require.EqualValues(t, 1, updated.RowsAffected())
	rest := execute(func() string { return request(t, http.MethodGet, route, user, "", http.StatusOK) })
	mcp := mcpStructuredResult(t, execute(func() string { return modern(user, tool, args, http.StatusOK) }))
	require.JSONEq(t, `{"branches":[{"name":"main","is_default":true}]}`, rest)
	require.JSONEq(t, rest, mcp)
	require.EqualValues(t, 2, ssh.Authentications.Load())
}
