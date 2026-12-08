package e2e

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"log/slog"
	"net/http"
	"net/http/cgi" //nolint:gosec // Synthetic Git HTTP backend on the pinned Go toolchain.
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/projectssvc"
	"github.com/Braidplane/braidplane-core/service/worker"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

type projectCleanupGitFixture struct {
	git, repo, remote, base string
	credentialSlug          slug.Slug
	credentialID            int
	pushes                  *atomic.Int32
	stack                   *datasourcee2e.Stack
}

func newProjectCleanupGitFixture(t *testing.T, ctx context.Context, db *pgxpool.Pool, org slug.Slug, kind model.DataSourceType) projectCleanupGitFixture {
	t.Helper()
	root, seed := t.TempDir(), t.TempDir()
	git, err := exec.LookPath("git")
	require.NoError(t, err)
	repo := filepath.Join(root, "fixture.git")
	gitCmd := func(args ...string) string { return cleanupGitOutput(t, ctx, git, seed, args...) }
	gitCmd("init", "--initial-branch=main")
	require.NoError(t, os.Mkdir(filepath.Join(seed, "pipelines"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(seed, "pipelines", "pipe.yml"), []byte("# owned\n"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(seed, "pipelines", "archived.yml"), []byte("# archived\n"), 0o600))
	gitCmd("add", "pipelines")
	gitCmd("-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "-c", "commit.gpgsign=false", "commit", "-m", "synthetic cleanup base")
	base := gitCmd("rev-parse", "HEAD")
	gitCmd("clone", "--bare", ".", repo)
	gitCmd("-C", repo, "config", "http.receivepack", "true")

	backend := &cgi.Handler{Path: git, Args: []string{"http-backend"}, Env: []string{"GIT_PROJECT_ROOT=" + root, "GIT_HTTP_EXPORT_ALL=1", "REMOTE_USER=fixture"}}
	const token = "synthetic-cleanup-git-token"
	pushes := &atomic.Int32{}
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, password, ok := r.BasicAuth()
		if !ok || user != "fixture" || password != token {
			t.Error("cleanup did not use the saved synthetic credential")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.Method == http.MethodPost && r.URL.Path == "/fixture.git/git-receive-pack" {
			pushes.Add(1)
		}
		backend.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	original := http.DefaultTransport
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	http.DefaultTransport = transport
	t.Cleanup(func() {
		http.DefaultTransport = original
		transport.CloseIdleConnections()
	})

	stack := datasourcee2e.NewStack(t, db)
	credential, err := stack.Credentials.CreateStaticSecret(ctx, credentialssvc.CreateStaticSecretParams{
		Owner:          credentialssvc.CredentialOwner{OrgSlug: org, DataSourceSlug: "cleanup-git-source"},
		CredentialType: credentialssvc.StaticCredentialTypeGit,
		PlaintextJSON:  []byte(`{"auth_type":"https","username":"fixture","token":"` + token + `"}`),
	})
	require.NoError(t, err)
	remote := server.URL + "/fixture.git"
	var credentialID int
	require.NoError(t, db.QueryRow(ctx, `
UPDATE data_sources SET credential_id=credentials.id, type=$3,
    config=jsonb_build_object('repo_url',$1::text,'default_branch','main','allow_private_hosts',true)
FROM credentials WHERE data_sources.id=81251 AND credentials.organization_id=81250 AND credentials.slug=$2
RETURNING credentials.id`, remote, credential.Slug, kind.String()).Scan(&credentialID))
	_, err = db.Exec(ctx, "UPDATE projects SET pipeline_backend_repo=$1 WHERE id=81252", remote)
	require.NoError(t, err)
	return projectCleanupGitFixture{git: git, repo: repo, remote: remote, base: base, credentialSlug: credential.Slug, credentialID: credentialID, pushes: pushes, stack: stack}
}

func cleanupGitOutput(t *testing.T, ctx context.Context, git, dir string, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(ctx, git, args...)
	cmd.Dir = dir
	cmd.Env = repostore.SanitizedGitEnv(os.Environ(), []string{"GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1"})
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", out)
	return strings.TrimSpace(string(out))
}

func (f projectCleanupGitFixture) run(t *testing.T, ctx context.Context, db *pgxpool.Pool, claim authorization.DeletedProjectCleanupClaim, args jobs.ProjectGitCleanupArgs) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	dispatch := make(proposalDispatchFixture, 1)
	logger := slog.New(slog.DiscardHandler)
	submitter, err := executionbroker.New(f.stack.Txm, cipher, dispatch, 15*time.Second, nil, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	isolated, err := executionbroker.New(postgres.NewTransactionManager(proposalExecutorPoolWithContext(t, ctx, db)), cipher, dispatch, 15*time.Second, connector.NewConnector, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, isolated.Close()) })
	executor := submitter.ProjectGitCleanupExecutor(f.stack.Service(t, nil), false, false)
	runner, err := projectssvc.NewProjectGitCleanupRunner(f.stack.Txm, executor)
	require.NoError(t, err)
	cleanupWorker := &worker.ProjectGitCleanupWorker{Runner: runner}
	job := &river.Job[jobs.ProjectGitCleanupArgs]{JobRow: &rivertype.JobRow{
		ID: claim.JobID, Kind: args.Kind(), Queue: jobs.DelegatedProjectGitCleanupQueue,
		Attempt: int(claim.Attempt), AttemptedAt: &claim.AttemptedAt,
	}, Args: args}
	done := make(chan error, 1)
	go func() { done <- cleanupWorker.Work(ctx, job) }()
	select {
	case id := <-dispatch:
		require.NoError(t, waitForFixtureExecution(ctx, db, id.String()))
		_, err := isolated.Process(ctx, id)
		require.NoError(t, err)
		var state string
		require.NoError(t, db.QueryRow(ctx, "SELECT state FROM execution_requests WHERE id=$1", id).Scan(&state))
		require.NoError(t, <-done)
		require.Equal(t, "succeeded", state)
	case err := <-done:
		t.Fatalf("cleanup stopped before dispatch: %v", err)
	case <-ctx.Done():
		t.Fatal("cleanup did not dispatch to the isolated executor")
	}

	require.EqualValues(t, 1, f.pushes.Load())
	require.Equal(t, f.base, cleanupGitOutput(t, ctx, f.git, f.repo, "rev-parse", "refs/heads/main^"))
	require.Equal(t, "D\tpipelines/pipe.yml", cleanupGitOutput(t, ctx, f.git, f.repo, "diff-tree", "--no-commit-id", "--name-status", "-r", "refs/heads/main"))
	require.ErrorIs(t, cleanupWorker.Work(ctx, job), authorization.ErrQueuedAuthorityLost)
	require.EqualValues(t, 1, f.pushes.Load())
}
