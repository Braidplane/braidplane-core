package e2e

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/http"
	"net/http/cgi" // #nosec G504 -- A loopback fixture runs Git's HTTP backend using the pinned Go toolchain.
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/executiondelivery"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
)

type staleBackendReviewDispatcher string

func (statement staleBackendReviewDispatcher) Dispatch(ctx context.Context, tx postgres.DBTX, _ uuid.UUID) error {
	_, err := tx.Exec(ctx, string(statement))
	return err
}

func TestReviewedBackendWorkerRevalidatesBeforeProviderContact(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	ctx := executiondelivery.WithInitiatingUser(t.Context(), "backend-reviewer")
	pool := e2edb.OpenIsolatedPostgresPool(t, "reviewed backend execution broker")
	_, err := pool.Exec(ctx, `
INSERT INTO organizations(slug,name) VALUES ('backend-review','Backend review');
INSERT INTO users(slug,email,role,verified_at) VALUES ('backend-reviewer','fixture@example.test','user',now());
INSERT INTO projects(organization_id,slug,name) SELECT id,'reviewed-project','Project' FROM organizations;
INSERT INTO roles(organization_id,slug,name) SELECT id,'review-authority','Review authority' FROM organizations;
INSERT INTO organization_members(organization_id,user_id,role_id) SELECT r.organization_id,u.id,r.id FROM roles r CROSS JOIN users u
WHERE r.slug='review-authority' AND u.slug='backend-reviewer';
INSERT INTO permissions(resource,action) VALUES ('projects','read'),('projects','update'),('pipelines','update'),('datasources','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions(role_id,permission_id) SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
WHERE r.slug='review-authority' AND (p.resource,p.action) IN (('projects','read'),('projects','update'),('pipelines','update'),('datasources','read'));
INSERT INTO credentials(organization_id,slug,kind,credential_type,status,encrypted_payload)
SELECT id,'github-key','static_secret','git','active','\x01' FROM organizations;
INSERT INTO data_sources(organization_id,credential_id,slug,name,type,config,is_active)
SELECT organization_id,id,'github-source','GitHub source','github','{"repository":{"web_url":"https://github.com/acme/fixture"}}',true FROM credentials;`)
	require.NoError(t, err)
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	txm := postgres.NewTransactionManager(pool)
	admission := testutil.FakeOperationAdmission{}
	executor, err := executionbroker.New(txm, cipher, executionbroker.NewPollerDispatcher(), 15*time.Second, func(context.Context, model.DataSourceType, []byte, []byte) (connector.Connector, error) {
		return nil, xerror.Unexpected().Detail("reviewed Git jobs should not construct a data connector")
	}, nil, admission)
	require.NoError(t, err)
	executor.EnableReviewedBackendExecution()
	require.NoError(t, executor.Start(ctx, 1))
	t.Cleanup(func() { require.NoError(t, executor.Close()) })

	readReview := func(t *testing.T) pipelinegit.ReviewedBackendExecution {
		t.Helper()
		var projectUpdatedAt time.Time
		reviewed := pipelinegit.ReviewedBackendExecution{
			Org: "backend-review", Project: "reviewed-project", Source: "github-source", Credential: "github-key",
			ProjectUpdatedAt: &projectUpdatedAt,
		}
		require.NoError(t, pool.QueryRow(ctx, `
SELECT p.updated_at,s.updated_at,s.connection_test_revision,c.updated_at
FROM organizations o JOIN projects p ON p.organization_id=o.id
JOIN data_sources s ON s.organization_id=o.id JOIN credentials c ON c.id=s.credential_id WHERE o.slug=$1`, reviewed.Org).
			Scan(&projectUpdatedAt, &reviewed.SourceUpdatedAt, &reviewed.ConnectionRevision, &reviewed.CredentialUpdatedAt))
		return reviewed
	}
	assertRejected := func(t *testing.T, sql staleBackendReviewDispatcher, snapshot bool) {
		t.Helper()
		api, err := executionbroker.New(txm, cipher, sql, 15*time.Second, nil, nil, admission)
		require.NoError(t, err)
		reviewed := readReview(t)
		auth := datasourcessvc.GitExecutionAuth{
			DataSourceType: model.DataSourceTypeGithub, GitWritable: true, GitDataSourceSlug: reviewed.Source.String(),
			GitCredentialSlug: reviewed.Credential.String(), GitCredentialRevision: reviewed.CredentialUpdatedAt.Format(time.RFC3339Nano),
			// A stale review must be rejected before attempting to decode or use this credential.
			CredentialsJSON: []byte("not-a-provider-credential"),
		}
		if snapshot {
			_, err = api.ExecuteGitSourceSnapshot(ctx, pipelinegit.RemoteSourceRequest{
				Reviewed: &reviewed, OrganizationSlug: reviewed.Org, DataSourceSlug: reviewed.Source,
				Auth: auth, Branch: "main", MaxBytes: 1024, MaxFiles: 10,
			})
		} else {
			_, err = api.ExecuteGitRepository(ctx, pipelinegit.RemoteRepositoryRequest{
				Reviewed: &reviewed, Auth: auth, Action: pipelinegit.RepositoryActionBootstrap,
				Operation: pipelinegit.RepositoryBootstrapOperation{OrganizationSlug: reviewed.Org, DataSourceSlug: reviewed.Source, Owner: "acme", Name: "fixture"},
			})
		}
		require.ErrorIs(t, err, pipelinegit.ErrReviewedBackendExecutionStale)
	}
	t.Run("changed project revision", func(t *testing.T) {
		const change = "UPDATE projects SET updated_at=updated_at+interval '1 second' WHERE slug='reviewed-project'"
		assertRejected(t, change, false)
		assertRejected(t, change, true)
	})
	t.Run("revoked browser permissions", func(t *testing.T) {
		const revoke = `DELETE FROM role_permissions rp USING roles r,permissions p
WHERE r.id=rp.role_id AND r.slug='review-authority' AND p.id=rp.permission_id AND (p.resource,p.action)=('pipelines','update')`
		assertRejected(t, revoke, false)
		assertRejected(t, revoke, true)
		_, err := pool.Exec(ctx, `INSERT INTO role_permissions(role_id,permission_id)
SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
WHERE r.slug='review-authority' AND (p.resource,p.action)=('pipelines','update')`)
		require.NoError(t, err)
	})
	var rejected int
	require.NoError(t, pool.QueryRow(ctx, `
SELECT count(*) FROM execution_requests r JOIN execution_reviewed_backend_targets t ON t.request_id=r.id
WHERE r.kind IN ('reviewed_backend_template_bootstrap','reviewed_backend_template_snapshot') AND r.state='failed'`).Scan(&rejected))
	require.Equal(t, 4, rejected)

	t.Run("current snapshot uses the guarded Git transport", func(t *testing.T) {
		remote, reads := reviewedBackendGitRemote(ctx, t)
		reviewed := readReview(t)
		api, err := executionbroker.New(txm, cipher, executionbroker.NewPollerDispatcher(), 15*time.Second, nil, nil, admission)
		require.NoError(t, err)
		snapshot, err := api.ExecuteGitSourceSnapshot(ctx, pipelinegit.RemoteSourceRequest{
			Reviewed: &reviewed, OrganizationSlug: reviewed.Org, DataSourceSlug: reviewed.Source,
			Auth: datasourcessvc.GitExecutionAuth{
				DataSourceType: model.DataSourceTypeGithub, GitWritable: true, GitDataSourceSlug: reviewed.Source.String(),
				GitCredentialSlug: reviewed.Credential.String(), GitCredentialRevision: reviewed.CredentialUpdatedAt.Format(time.RFC3339Nano),
				ConfigJSON:      fmt.Appendf(nil, `{"repo_url":%q,"default_branch":"main","allow_private_hosts":true}`, remote),
				CredentialsJSON: []byte(`{"auth_type":"https","username":"fixture","token":"synthetic-reviewed-token"}`),
			},
			Branch: "main", MaxBytes: 1024, MaxFiles: 10,
		})
		require.NoError(t, err)
		require.Equal(t, []byte("# reviewed fixture\n"), snapshot.Files["README.md"])
		require.NotNil(t, snapshot.LastAppliedCommit)
		require.Positive(t, reads.Load())
	})
}

func reviewedBackendGitRemote(ctx context.Context, t *testing.T) (string, *atomic.Int32) {
	t.Helper()
	root, seed := t.TempDir(), t.TempDir()
	git, err := exec.LookPath("git")
	require.NoError(t, err)
	run := func(args ...string) {
		t.Helper()
		cmd := exec.CommandContext(ctx, git, args...)
		cmd.Dir = seed
		cmd.Env = repostore.SanitizedGitEnv(os.Environ(), []string{"GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1"})
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", output)
	}
	run("init", "--initial-branch=main")
	require.NoError(t, os.WriteFile(filepath.Join(seed, "README.md"), []byte("# reviewed fixture\n"), 0o600))
	run("add", "README.md")
	run("-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit", "--no-gpg-sign", "-m", "seed fixture")
	run("clone", "--bare", ".", filepath.Join(root, "fixture.git"))
	backend := &cgi.Handler{Path: git, Args: []string{"http-backend"}, Env: []string{"GIT_PROJECT_ROOT=" + root, "GIT_HTTP_EXPORT_ALL=1", "REMOTE_USER=fixture"}}
	reads := &atomic.Int32{}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, token, ok := r.BasicAuth()
		if !ok || user != "fixture" || token != "synthetic-reviewed-token" {
			t.Error("reviewed snapshot did not use the saved synthetic credential")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		reads.Add(1)
		backend.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	previous := http.DefaultTransport
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	http.DefaultTransport = transport
	t.Cleanup(func() {
		http.DefaultTransport = previous
		transport.CloseIdleConnections()
	})
	return server.URL + "/fixture.git", reads
}
