package e2e

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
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

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/odcs"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/postgres/githubapps"
	"github.com/Braidplane/braidplane-core/postgres/projects"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/projectssvc"
)

type odcsImportSourceFixture struct {
	pipelinegit.SourceResolver
	postgres.TransactionManager
	beforeCommit func(context.Context) error
}

func (f *odcsImportSourceFixture) RunInTx(ctx context.Context, run func(context.Context, postgres.DBTX) error) error {
	return f.TransactionManager.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		if err := run(ctx, tx); err != nil {
			return err
		}
		if f.beforeCommit != nil {
			return f.beforeCommit(ctx)
		}
		return nil
	})
}

func (f *odcsImportSourceFixture) Resolve(ctx context.Context, org slug.Slug, request pipelinegit.SourceRequest) (*pipelinegit.Source, error) {
	if f.SourceResolver == nil {
		return nil, xerror.ExecutionUnavailable().Detail("Git source fixture is unavailable")
	}
	return f.SourceResolver.Resolve(ctx, org, request)
}

func (f *odcsImportSourceFixture) SupportsDelegatedProjectSource() bool {
	source, ok := f.SourceResolver.(interface{ SupportsDelegatedProjectSource() bool })
	return ok && source.SupportsDelegatedProjectSource()
}

type projectBackendAdoptionFixture struct {
	projectssvc.Service
	adopt projectssvc.Service
}

func (f *projectBackendAdoptionFixture) SupportsDelegatedBackendAdoption() bool {
	return f.adopt != nil
}

func (f *projectBackendAdoptionFixture) SetProjectPipelineBackend(ctx context.Context, org, project slug.Slug, request model.SetProjectPipelineBackend) (*model.Project, error) {
	if f.adopt != nil {
		return f.adopt.SetProjectPipelineBackend(ctx, org, project, request)
	}
	return f.Service.SetProjectPipelineBackend(ctx, org, project, request)
}

func checkDelegatedODCSImport(t *testing.T, db *pgxpool.Pool, projectService *projectBackendAdoptionFixture, pipelineStore pipelinesvc.PipelineStore,
	source *odcsImportSourceFixture,
	request func(*testing.T, string, string, string, string, int) string,
	userToken, machineToken string, issueUser func(*testing.T, slug.Slug) string, modern, legacy mcpFixtureCall,
) {
	t.Helper()
	ctx := t.Context()
	poolConfig := db.Config().Copy()
	poolConfig.MaxConns = 1
	oneConnection, err := pgxpool.NewWithConfig(ctx, poolConfig)
	require.NoError(t, err)
	t.Cleanup(oneConnection.Close)
	stack := datasourcee2e.NewStack(t, oneConnection)
	originalTransactions := source.TransactionManager
	source.TransactionManager = stack.Txm
	t.Cleanup(func() { source.TransactionManager = originalTransactions })
	const (
		project           = "odcs-import-fixture"
		sourceSlug        = "odcs-import-git"
		path              = "/organizations/first/projects/" + project + "/contracts/import"
		preview           = `{"apply":false,"expected_commit":""}`
		syntheticODCS     = `{"kind":"DataContract","apiVersion":"v3.2.0","id":"import-fixture","version":"1","schema":[{"id":"row","name":"Rows","properties":[{"name":"id","logicalType":"integer","required":true}]}]}`
		pipelineDirectory = "team/pipelines"
		pipelineSpec      = `{"metadata":{"slug":"fixture-pipeline","name":"Synthetic reconcile fixture"},"steps":[{"kind":"query","slug":"read-orders","query":{"data_source_ref":"warehouse","operation_type":"sql","operation_ref":"fetch-orders","output_contract_ref":{"contract_slug":%q,"revision_slug":%q,"schema_object_id":"row","representation":"rows"}}}]}`
	)
	root := t.TempDir()
	repo := filepath.Join(root, "fixture.git")
	git, err := exec.LookPath("git")
	require.NoError(t, err)
	require.NoError(t, os.MkdirAll(filepath.Join(repo, "contracts"), 0o700))
	runGit := func(args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(ctx, git, args...)
		cmd.Dir = repo
		cmd.Env = repostore.SanitizedGitEnv(os.Environ(), []string{"GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1"})
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", output)
		return strings.TrimSpace(string(output))
	}
	runGit("init", "--initial-branch=main")
	originalArtifact := []byte(syntheticODCS + strings.Repeat("\n", 50<<10))
	require.NoError(t, os.WriteFile(filepath.Join(repo, "contracts", "sample.json"), originalArtifact, 0o600))
	require.NoError(t, os.MkdirAll(filepath.Join(repo, pipelineDirectory), 0o700))
	revision, err := odcs.Record(json.RawMessage(syntheticODCS), "import-fixture")
	require.NoError(t, err)
	contractSlug := fmt.Sprintf("odcs-%x", sha256.Sum256([]byte("import-fixture")))
	revisionSlug := "sha256-" + strings.TrimPrefix(revision.Digest, "sha256:")
	spec := fmt.Sprintf(pipelineSpec, contractSlug, revisionSlug)
	require.NoError(t, os.WriteFile(filepath.Join(repo, pipelineDirectory, "fixture.pipeline.json"), []byte(spec), 0o600))
	runGit("add", "contracts", pipelineDirectory)
	runGit("-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit", "--no-gpg-sign", "-m", "fixture")
	commit := runGit("rev-parse", "HEAD")

	execSQL := func(query string, args ...any) {
		t.Helper()
		_, err := db.Exec(ctx, query, args...)
		require.NoError(t, err)
	}
	var contacts atomic.Int32
	var rotateDuringPreflight atomic.Bool
	backend := &cgi.Handler{
		Path: git,
		Args: []string{"http-backend"},
		Env:  []string{"GIT_PROJECT_ROOT=" + root, "GIT_HTTP_EXPORT_ALL=1", "REMOTE_USER=fixture"},
	}
	provider := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		contacts.Add(1)
		user, password, ok := r.BasicAuth()
		assert.True(t, ok)
		assert.Equal(t, "fixture", user)
		assert.Equal(t, "synthetic-odcs-import-token", password)
		if rotateDuringPreflight.Swap(false) {
			_, err := db.Exec(ctx, "UPDATE data_sources SET connection_test_revision=connection_test_revision+1 WHERE organization_id=10 AND slug=$1", sourceSlug)
			assert.NoError(t, err)
		}
		backend.ServeHTTP(w, r)
	}))
	t.Cleanup(provider.Close)
	originalTransport := http.DefaultTransport
	http.DefaultTransport = provider.Client().Transport
	t.Cleanup(func() { http.DefaultTransport = originalTransport })

	remote := provider.URL + "/fixture.git"
	credential, err := stack.Credentials.CreateStaticSecret(ctx, credentialssvc.CreateStaticSecretParams{
		Owner:          credentialssvc.CredentialOwner{OrgSlug: "first", DataSourceSlug: sourceSlug},
		CredentialType: credentialssvc.StaticCredentialTypeGit,
		PlaintextJSON:  []byte(`{"auth_type":"https","username":"fixture","token":"synthetic-odcs-import-token"}`),
	})
	require.NoError(t, err)
	execSQL(`INSERT INTO data_sources(organization_id,credential_id,name,slug,type,is_active,config)
SELECT 10,id,'ODCS import Git',$1,'git',true,jsonb_build_object('repo_url',$2::text,'default_branch','main','allow_private_hosts',true)
FROM credentials WHERE organization_id=10 AND slug=$3`, sourceSlug, remote, credential.Slug)
	execSQL(`INSERT INTO projects(organization_id,name,slug) VALUES(10,'ODCS import fixture','odcs-import-fixture');
INSERT INTO roles(organization_id,name,slug) VALUES(10,'ODCS importer','odcs-import-fixture');
INSERT INTO permissions(resource,action) VALUES ('projects','create'),('datasources','read'),('pipelines','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions(role_id,permission_id)
SELECT r.id,p.id FROM roles r CROSS JOIN permissions p WHERE r.organization_id=10 AND r.slug='odcs-import-fixture'
AND (p.resource,p.action) IN (('projects','create'),('datasources','read'),('pipelines','update'));
INSERT INTO authorization_scoped_grants(organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10, actor.member_id,actor.api_key_id,r.id,'resource','projects',p.id FROM projects p
JOIN roles r ON (r.organization_id,r.slug)=(10,'odcs-import-fixture')
CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
WHERE (p.organization_id,p.slug)=(10,'odcs-import-fixture');`)
	require.NoError(t, projects.NewRepository().SetPipelineBackend(ctx, db, &projects.SetPipelineBackendParams{
		OrgSlug: "first", Slug: project, PipelineBackendDataSourceSlug: sourceSlug,
		PipelineBackendRepo: repostore.NormalizeRemoteURL(remote), PipelineBackendTrackedBranch: "main", PipelineBackendPipelineDir: pipelineDirectory,
	}))

	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	logger := slog.New(slog.DiscardHandler)
	dispatch := make(proposalDispatchFixture, 1)
	broker, err := executionbroker.New(stack.Txm, cipher, dispatch, 10*time.Second, nil, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, broker.Close()) })
	executor, err := executionbroker.New(postgres.NewTransactionManager(proposalExecutorPool(t, db)), cipher, dispatch,
		10*time.Second, connector.NewConnector, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, executor.Close()) })
	sources := stack.ServiceWithConfig(t, datasourcee2e.ServiceConfig{})
	source.SourceResolver, err = pipelinegit.NewRemoteSourceResolver(projectService, sources, broker, 8<<20)
	require.NoError(t, err)
	t.Cleanup(func() { source.SourceResolver = nil })

	call := func(transport mcpFixtureCall, token, body string) string {
		return transport(token, "import_odcs_artifacts", mcpODCSArguments(t, project, "", "", body, nil), http.StatusOK)
	}
	execSQL(`INSERT INTO roles(organization_id,name,slug) VALUES(10,'ODCS project-only member','odcs-project-only');
INSERT INTO users(slug,email,role,verified_at) VALUES('odcs-project-only','odcs-project-only@example.test','user',now());
INSERT INTO organization_members(organization_id,user_id,role_id)
SELECT 10,u.id,r.id FROM users u JOIN roles r ON (r.organization_id,r.slug)=(10,'odcs-project-only')
WHERE u.slug='odcs-project-only';
INSERT INTO authorization_scoped_grants(organization_id,member_id,role_id,scope,target_kind,target_id)
SELECT 10,m.id,r.id,'resource','projects',p.id FROM projects p
JOIN roles r ON (r.organization_id,r.slug)=(10,'odcs-import-fixture')
JOIN users u ON u.slug='odcs-project-only'
JOIN organization_members m ON (m.organization_id,m.user_id)=(10,u.id)
WHERE (p.organization_id,p.slug)=(10,'odcs-import-fixture');`)
	projectOnly := issueUser(t, "odcs-project-only")
	withoutSourceRead := call(modern, projectOnly, preview)
	require.Contains(t, withoutSourceRead, `"isError":true`, withoutSourceRead)
	excerptArgs := func(commit, fingerprint string, offset int) string {
		return fmt.Sprintf(`{"apply":false,"expected_commit":%q,"artifact_preview":{"index":0,"byte_offset":%d,"source_fingerprint":%q}}`, commit, offset, fingerprint)
	}
	requireMCPErrorCode(t, call(modern, projectOnly, excerptArgs(commit, "sha256:"+strings.Repeat("0", 64), 0)), "AUTH_FORBIDDEN")
	require.Zero(t, contacts.Load())
	require.Empty(t, dispatch)

	execSQL(`INSERT INTO authorization_scoped_grants(organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10,actor.member_id,actor.api_key_id,r.id,'resource','datasources',ds.id FROM data_sources ds
JOIN roles r ON (r.organization_id,r.slug)=(10,'odcs-import-fixture')
CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
WHERE (ds.organization_id,ds.slug)=(10,'odcs-import-git')`)
	execute := func(request func() string) string {
		t.Helper()
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		done := make(chan error, 1)
		go func() {
			select {
			case id := <-dispatch:
				if err := waitForFixtureExecution(ctx, db, id.String()); err != nil {
					done <- err
					return
				}
				_, err := executor.Process(ctx, id)
				done <- err
			case <-ctx.Done():
				done <- ctx.Err()
			}
		}()
		response := request()
		require.NoError(t, <-done, response)
		return response
	}
	rest := execute(func() string { return request(t, http.MethodPost, path, userToken, preview, http.StatusOK) })
	require.Contains(t, rest, `"original":`)
	require.Contains(t, rest, commit)
	var initial api.ODCSArtifactImport
	require.NoError(t, json.Unmarshal([]byte(rest), &initial))
	require.NotNil(t, initial.SourceFingerprint)
	fingerprint := *initial.SourceFingerprint
	artifactCount := func() int {
		t.Helper()
		var count int
		err := db.QueryRow(ctx, `SELECT count(*) FROM odcs_contracts c JOIN projects p ON p.id=c.project_id
WHERE p.organization_id=10 AND p.slug=$1`, slug.Slug(project)).Scan(&count)
		require.NoError(t, err)
		return count
	}
	for _, client := range []struct {
		transport mcpFixtureCall
		token     string
	}{{modern, userToken}, {legacy, machineToken}} {
		response := execute(func() string { return call(client.transport, client.token, preview) })
		result := mcpStructuredResult(t, response)
		require.Contains(t, result, commit)
		require.Contains(t, result, `"applied":false`)
		require.Contains(t, result, `"artifact_count":1`)
		require.Contains(t, result, "contracts/sample.json")
		require.NotContains(t, result, `"original":`)
		var receipt api.ODCSArtifactImport
		require.NoError(t, json.Unmarshal([]byte(result), &receipt))
		require.Equal(t, initial.SourceFingerprint, receipt.SourceFingerprint)
	}
	t.Run("read the original preview at an exact commit through REST and MCP", func(t *testing.T) {
		readPreview := func(raw string) *api.ODCSArtifactPreview {
			t.Helper()
			var envelope struct {
				Commit            string                   `json:"commit"`
				Applied           bool                     `json:"applied"`
				SourceFingerprint string                   `json:"source_fingerprint"`
				ArtifactPreview   *api.ODCSArtifactPreview `json:"artifact_preview"`
			}
			require.NoError(t, json.Unmarshal([]byte(raw), &envelope))
			require.Equal(t, commit, envelope.Commit)
			require.False(t, envelope.Applied)
			require.Equal(t, fingerprint, envelope.SourceFingerprint)
			part := envelope.ArtifactPreview
			require.NotNil(t, part)
			require.Equal(t, 0, part.Index)
			require.Equal(t, 1, part.ArtifactCount)
			require.Equal(t, "contracts/sample.json", part.Artifact.Path)
			require.Equal(t, len(originalArtifact), part.OriginalSize)
			require.Equal(t, fmt.Sprintf("sha256:%x", sha256.Sum256(originalArtifact)), part.Artifact.ArtifactDigest)
			return part
		}
		first := readPreview(mcpStructuredResult(t, execute(func() string {
			return call(modern, userToken, excerptArgs(commit, fingerprint, 0))
		})))
		require.Zero(t, first.ByteOffset)
		require.NotNil(t, first.NextByteOffset)
		require.Equal(t, len(first.Original), *first.NextByteOffset)
		last := readPreview(mcpStructuredResult(t, execute(func() string {
			return call(legacy, machineToken, excerptArgs(commit, fingerprint, *first.NextByteOffset))
		})))
		require.Equal(t, *first.NextByteOffset, last.ByteOffset)
		require.Nil(t, last.NextByteOffset)
		complete := make([]byte, 0, len(originalArtifact))
		complete = append(append(complete, first.Original...), last.Original...)
		require.True(t, bytes.Equal(originalArtifact, complete), "original bytes must match across both protocol revisions")
		rest := readPreview(execute(func() string {
			return request(t, http.MethodPost, path, userToken, excerptArgs(commit, fingerprint, last.ByteOffset), http.StatusOK)
		}))
		require.Equal(t, last, rest)
		requireMCPErrorCode(t, execute(func() string {
			return call(legacy, machineToken, excerptArgs(strings.Repeat("0", 40), fingerprint, last.ByteOffset))
		}), "ODCS_IMPORT_CONFLICT")

		runGit("branch", "preview-mirror")
		execSQL("UPDATE projects SET pipeline_backend_tracked_branch='preview-mirror' WHERE organization_id=10 AND slug=$1", project)
		requireMCPErrorCode(t, execute(func() string {
			return call(legacy, machineToken, excerptArgs(commit, fingerprint, last.ByteOffset))
		}), "ODCS_IMPORT_CONFLICT")
		execSQL("UPDATE projects SET pipeline_backend_tracked_branch='main' WHERE organization_id=10 AND slug=$1", project)

		contactsBefore := contacts.Load()
		invalid := strings.Replace(excerptArgs(commit, fingerprint, 0), `"apply":false`, `"apply":true`, 1)
		requireMCPErrorCode(t, call(modern, userToken, invalid), "VALIDATION_FAILED")
		request(t, http.MethodPost, path, userToken, invalid, http.StatusBadRequest)
		nullSelection := fmt.Sprintf(`{"apply":true,"expected_commit":%q,"artifact_preview":null}`, commit)
		request(t, http.MethodPost, path, userToken, nullSelection, http.StatusBadRequest)
		requireMCPErrorCode(t, call(legacy, machineToken, nullSelection), "VALIDATION_FAILED")
		require.Equal(t, contactsBefore, contacts.Load())
		require.Empty(t, dispatch)
		require.Zero(t, artifactCount())
	})
	require.Zero(t, artifactCount())

	apply := fmt.Sprintf(`{"apply":true,"expected_commit":%q}`, commit)
	before := contacts.Load()
	rotateDuringPreflight.Store(true)
	denied := execute(func() string { return call(modern, userToken, apply) })
	require.Contains(t, denied, `"isError":true`, denied)
	require.Equal(t, before+1, contacts.Load())
	require.Zero(t, artifactCount())

	changed := fmt.Sprintf(`{"apply":true,"expected_commit":%q}`, strings.Repeat("0", 40))
	conflict := execute(func() string { return call(legacy, machineToken, changed) })
	require.Contains(t, conflict, "ODCS_IMPORT_CONFLICT", conflict)
	require.Zero(t, artifactCount())

	var checkedLocks atomic.Bool
	checkLock := func(ctx context.Context, query string, arg any) error {
		concurrent, err := db.Begin(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = concurrent.Rollback(ctx) }()
		if _, err := concurrent.Exec(ctx, "SET LOCAL lock_timeout='50ms'"); err != nil {
			return err
		}
		_, err = concurrent.Exec(ctx, query, arg)
		var pgErr *pgconn.PgError
		if !xerror.As(err, &pgErr) || pgErr.Code != "55P03" {
			return xerror.Unexpected().With(err).Detail("concurrent authority change should wait for ODCS apply")
		}
		return nil
	}
	source.beforeCommit = func(ctx context.Context) error {
		if err := checkLock(ctx, "UPDATE projects SET pipeline_backend_tracked_branch='other' WHERE organization_id=10 AND slug=$1", project); err != nil {
			return err
		}
		if err := checkLock(ctx, `UPDATE mcp_oauth_grants SET revoked_at=clock_timestamp()
WHERE grant_id=(SELECT grant_id FROM mcp_oauth_credentials WHERE credential_hash=$1)`, oauthflow.HashState(machineToken)); err != nil {
			return err
		}
		if err := checkLock(ctx, `DELETE FROM authorization_scoped_grants
WHERE role_id=(SELECT id FROM roles WHERE organization_id=10 AND slug=$1) AND api_key_id=15`, project); err != nil {
			return err
		}
		if err := checkLock(ctx, "UPDATE credentials SET updated_at=clock_timestamp() WHERE organization_id=10 AND slug=$1", credential.Slug); err != nil {
			return err
		}
		checkedLocks.Store(true)
		return nil
	}
	applied := execute(func() string { return call(legacy, machineToken, apply) })
	source.beforeCommit = nil
	require.Contains(t, mcpStructuredResult(t, applied), `"applied":true`)
	require.True(t, checkedLocks.Load())
	require.Equal(t, 1, artifactCount())
	var original []byte
	err = db.QueryRow(ctx, `SELECT a.original FROM odcs_artifacts a
JOIN projects p ON (p.organization_id,p.id)=(a.organization_id,a.project_id)
WHERE (p.organization_id,p.slug)=(10,$1) AND a.source_commit=$2 AND a.source_path='contracts/sample.json'`, project, commit).Scan(&original)
	require.NoError(t, err)
	require.Equal(t, sha256.Sum256(originalArtifact), sha256.Sum256(original))

	t.Run("catalog waits for credential changes before locking the source", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		rotation, err := db.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = rotation.Rollback(ctx) }()
		_, err = rotation.Exec(ctx, "SELECT id FROM credentials WHERE organization_id=10 AND slug=$1 FOR UPDATE", credential.Slug)
		require.NoError(t, err)
		reader, err := oneConnection.Acquire(ctx)
		require.NoError(t, err)
		pid := reader.Conn().PgConn().PID()
		done := make(chan error, 1)
		go func() {
			defer reader.Release()
			tx, err := reader.Begin(ctx)
			if err == nil {
				defer func() { _ = tx.Rollback(ctx) }()
				err = datasources.LockProjectGitDataSource(ctx, tx, "first", sourceSlug)
			}
			done <- err
		}()
		require.Eventually(t, func() bool {
			var waiting bool
			err := db.QueryRow(ctx, "SELECT cardinality(pg_blocking_pids($1)) > 0", pid).Scan(&waiting)
			return err == nil && waiting
		}, 2*time.Second, 10*time.Millisecond)
		_, err = rotation.Exec(ctx, "SET LOCAL lock_timeout='250ms'")
		require.NoError(t, err)
		_, err = rotation.Exec(ctx, "UPDATE data_sources SET connection_test_revision=connection_test_revision+1 WHERE organization_id=10 AND slug=$1", sourceSlug)
		require.NoError(t, err)
		require.NoError(t, rotation.Commit(ctx))
		require.NoError(t, <-done)
	})

	t.Run("catalog apply locks the exact managed GitHub binding", func(t *testing.T) {
		const installationID, accountID, repositoryID = int64(24947), int64(24948), int64(24949)
		const repository = "import-fixture/contracts"
		execSQL(`WITH installation AS (
  INSERT INTO github_app_installations(organization_id,installation_id,account_id,account_login,account_type,repository_selection)
  VALUES (10,24947,24948,'import-fixture','Organization','selected') RETURNING id
)
INSERT INTO github_app_repositories(organization_id,installation_id,repository_id,full_name,owner_login,name)
SELECT 10,id,24949,'import-fixture/contracts','import-fixture','contracts' FROM installation`)
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(ctx), `DELETE FROM github_app_repositories
WHERE organization_id=10 AND repository_id=24949;
DELETE FROM github_app_installations WHERE organization_id=10 AND installation_id=24947`)
			require.NoError(t, err)
		})
		binding := model.GitHubFileReadBinding{InstallationID: installationID, AccountID: accountID}
		transactions := postgres.NewTransactionManager(oneConnection)
		require.NoError(t, transactions.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
			if err := githubapps.LockRepositoryBinding(ctx, tx, "first", binding, repositoryID, repository); err != nil {
				return err
			}
			if err := checkLock(ctx, "UPDATE github_app_installations SET suspended_at=now() WHERE installation_id=$1", installationID); err != nil {
				return err
			}
			return checkLock(ctx, "UPDATE github_app_repositories SET removed_at=now() WHERE organization_id=10 AND repository_id=$1", repositoryID)
		}))
		execSQL("UPDATE github_app_repositories SET removed_at=now() WHERE organization_id=10 AND repository_id=$1", repositoryID)
		err := transactions.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
			return githubapps.LockRepositoryBinding(ctx, tx, "first", binding, repositoryID, repository)
		})
		require.ErrorIs(t, err, githubapps.ErrNotFound)
	})

	t.Run("reconciliation scans only the pinned directory", func(t *testing.T) {
		const reconcilePath = "/organizations/first/projects/" + project + "/pipelines:reconcile"
		const dryRun = `{"dry_run":true}`
		mcp := func(call mcpFixtureCall, token, body string) string {
			return call(token, "reconcile_pipelines", mcpODCSArguments(t, project, "", "", body, nil), http.StatusOK)
		}
		pipelineCount := func() int {
			var count int
			err := db.QueryRow(ctx, `SELECT count(*) FROM pipeline_specs s JOIN projects p ON p.id=s.project_id
WHERE p.organization_id=10 AND p.slug=$1 AND s.slug='fixture-pipeline' AND s.deleted_at IS NULL`, project).Scan(&count)
			require.NoError(t, err)
			return count
		}
		before := contacts.Load()
		require.Contains(t, mcp(modern, userToken, `{"dry_run":true,"pipeline_dir":"contracts"}`), "AUTH_FORBIDDEN")
		require.Contains(t, mcp(legacy, machineToken, `{"dry_run":false}`), "VALIDATION_FAILED")
		require.Equal(t, before, contacts.Load())
		require.Empty(t, dispatch)

		withoutContractScope := execute(func() string { return mcp(modern, userToken, dryRun) })
		var refused api.PipelineReconcileResponse
		require.NoError(t, json.Unmarshal([]byte(mcpStructuredResult(t, withoutContractScope)), &refused))
		require.Equal(t, 1, refused.Summary.Failed)
		require.Zero(t, refused.Summary.Synced)
		require.Zero(t, pipelineCount())
		execSQL(`INSERT INTO role_permissions(role_id,permission_id)
SELECT r.id,p.id FROM roles r CROSS JOIN permissions p WHERE r.organization_id=10 AND r.slug='odcs-import-fixture'
AND (p.resource,p.action)=('projects','read')`)
		execSQL(`INSERT INTO authorization_scoped_grants(organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10, actor.member_id,actor.api_key_id,r.id,'resource','contracts',c.id FROM odcs_contracts c
JOIN roles r ON (r.organization_id,r.slug)=(10,'odcs-import-fixture')
CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
WHERE (c.organization_id,c.slug)=(10,$1)`, contractSlug)
		previewREST := execute(func() string { return request(t, http.MethodPost, reconcilePath, userToken, dryRun, http.StatusOK) })
		var report api.PipelineReconcileResponse
		require.NoError(t, json.Unmarshal([]byte(previewREST), &report))
		require.True(t, report.DryRun)
		require.Equal(t, pipelineDirectory, report.PipelineDir)
		require.Equal(t, 1, report.Summary.Synced)
		require.Equal(t, "fixture-pipeline", report.Synced[0].PipelineSlug)
		require.Equal(t, commit, *report.Source.Commit)
		require.Zero(t, pipelineCount())
		for _, client := range []struct {
			transport mcpFixtureCall
			token     string
		}{{modern, userToken}, {legacy, machineToken}} {
			toolResult := execute(func() string { return mcp(client.transport, client.token, dryRun) })
			var projected api.PipelineReconcileResponse
			require.NoError(t, json.Unmarshal([]byte(mcpStructuredResult(t, toolResult)), &projected))
			require.Equal(t, report.Source, projected.Source)
			require.Equal(t, report.Summary, projected.Summary)
		}
		applySource, err := json.Marshal(report.Source)
		require.NoError(t, err)
		apply := fmt.Sprintf(`{"dry_run":false,"pipeline_dir":%q,"expected_source":%s}`, report.PipelineDir, applySource)
		before = contacts.Load()
		execSQL("UPDATE projects SET pipeline_backend_pipeline_dir='other' WHERE organization_id=10 AND slug=$1", project)
		require.Contains(t, mcp(legacy, machineToken, apply), "AUTH_FORBIDDEN")
		require.Equal(t, before, contacts.Load())
		require.Zero(t, pipelineCount())
		execSQL("UPDATE projects SET pipeline_backend_pipeline_dir=$2 WHERE organization_id=10 AND slug=$1", project, pipelineDirectory)
		rotateDuringPreflight.Store(true)
		denial := execute(func() string { return mcp(modern, userToken, apply) })
		require.Contains(t, denial, `"isError":true`, denial)
		require.Equal(t, before+1, contacts.Load())
		require.Zero(t, pipelineCount())
		applied := execute(func() string { return mcp(legacy, machineToken, apply) })
		require.Contains(t, mcpStructuredResult(t, applied), "fixture-pipeline")
		require.Equal(t, 1, pipelineCount())

		t.Run("reads exact retained preview and apply reports", func(t *testing.T) {
			const staleCount = 64
			execSQL(`INSERT INTO pipeline_specs(project_id,slug,spec_jsonb,source_path,source_ref,last_applied_commit)
SELECT p.id,'stale-'||n,'{}',$2||n||'.pipeline.json','refs/heads/main',$3
FROM projects p CROSS JOIN generate_series(1,$4::integer) n WHERE p.organization_id=10 AND p.slug=$1`,
				project, pipelineDirectory+"/"+strings.Repeat("synthetic-directory/", 100), commit, staleCount)
			type retainedReceipt struct {
				ID         string `json:"id"`
				SizeBytes  int    `json:"size_bytes"`
				ChunkBytes int    `json:"chunk_bytes"`
				SHA256     string `json:"sha256"`
			}
			type result struct {
				api.PipelineReconcileResponse
				DetailsTruncated bool            `json:"details_truncated"`
				Report           retainedReceipt `json:"report"`
			}
			capture := func(call mcpFixtureCall, token, body string) retainedReceipt {
				t.Helper()
				response := execute(func() string { return mcp(call, token, body) })
				var inline result
				require.NoError(t, json.Unmarshal([]byte(mcpStructuredResult(t, response)), &inline))
				require.True(t, inline.DetailsTruncated)
				require.NotEmpty(t, inline.Report.ID)
				require.Greater(t, inline.Report.SizeBytes, 96*1024)
				require.Equal(t, 48*1024, inline.Report.ChunkBytes)
				require.Empty(t, inline.Deleted)
				return inline.Report
			}
			previewReceipt := capture(modern, userToken, dryRun)
			applyReceipt := capture(legacy, machineToken, apply)
			require.NotEqual(t, previewReceipt.ID, applyReceipt.ID)
			var remaining int
			require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM pipeline_specs s JOIN projects p ON p.id=s.project_id
WHERE p.organization_id=10 AND p.slug=$1 AND s.slug LIKE 'stale-%' AND s.deleted_at IS NULL`, project).Scan(&remaining))
			require.Zero(t, remaining)
			selector := func(id string, sequence int) string {
				return fmt.Sprintf(`{"report_chunk":{"id":%q,"sequence":%de0}}`, id, sequence)
			}
			contactsAfterApply := contacts.Load()
			for _, journey := range []struct {
				call    mcpFixtureCall
				token   string
				receipt retainedReceipt
				dryRun  bool
			}{{modern, userToken, previewReceipt, true}, {legacy, machineToken, applyReceipt, false}} {
				forbidden := mcp(journey.call, journey.token, fmt.Sprintf(`{"dry_run":true,"report_chunk":{"id":%q,"sequence":0}}`, journey.receipt.ID))
				require.Contains(t, forbidden, `"isError":true`)
				var reportBytes []byte
				for sequence := 0; sequence*journey.receipt.ChunkBytes < journey.receipt.SizeBytes; sequence++ {
					response := mcp(journey.call, journey.token, selector(journey.receipt.ID, sequence))
					var chunk struct {
						Report   retainedReceipt `json:"report"`
						Sequence int             `json:"sequence"`
						Bytes    []byte          `json:"bytes"`
					}
					require.NoError(t, json.Unmarshal([]byte(mcpStructuredResult(t, response)), &chunk))
					require.Equal(t, journey.receipt, chunk.Report)
					require.Equal(t, sequence, chunk.Sequence)
					require.LessOrEqual(t, len(chunk.Bytes), journey.receipt.ChunkBytes)
					reportBytes = append(reportBytes, chunk.Bytes...)
				}
				require.Len(t, reportBytes, journey.receipt.SizeBytes)
				require.Equal(t, journey.receipt.SHA256, fmt.Sprintf("%x", sha256.Sum256(reportBytes)))
				var full result
				require.NoError(t, json.Unmarshal(reportBytes, &full))
				require.Equal(t, journey.dryRun, full.DryRun)
				require.False(t, full.DetailsTruncated)
				require.Equal(t, report.Source, full.Source)
				require.Len(t, full.Deleted, staleCount)
			}
			require.Contains(t, mcp(legacy, machineToken, selector(previewReceipt.ID, 0)), "NOT_FOUND")
			execSQL(`DELETE FROM authorization_scoped_grants g USING odcs_contracts c WHERE g.organization_id=10
AND g.member_id=19 AND g.target_kind='contracts' AND g.target_id=c.id AND c.slug=$1`, contractSlug)
			require.Contains(t, mcp(modern, userToken, selector(previewReceipt.ID, 0)), "AUTH_FORBIDDEN")
			require.Equal(t, contactsAfterApply, contacts.Load(), "reading a report does not reread the Git backend")
		})
	})
	t.Run("adoption binds an unconfigured project and saved Git source", func(t *testing.T) {
		const adoptionProject = "adopt-git-fixture"
		const adoptionDirectory = "new/pipelines"
		const branch, restBranch = "adoption", "adoption-rest"
		const restProject = "adopt-rest-fixture"
		runGit("switch", "-c", branch)
		require.NoError(t, os.MkdirAll(filepath.Join(repo, adoptionDirectory), 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(repo, adoptionDirectory, "adopted.pipeline.json"), []byte(
			`{"metadata":{"slug":"adopted","name":"Adopted pipeline"},"steps":[{"kind":"query","slug":"read","query":{"data_source_ref":"warehouse","operation_type":"sql","operation_ref":"fetch-orders"}}]}`), 0o600))
		runGit("add", adoptionDirectory)
		runGit("-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit", "--no-gpg-sign", "-m", "adoption fixture")
		adoptionCommit := runGit("rev-parse", "HEAD")
		runGit("branch", restBranch)
		runGit("switch", "main")
		projectService.adopt = projectssvc.New(stack.Txm, projects.NewRepository(), nil, nil, sources,
			pipelineStore, nil, nil, nil, projectssvc.WithRemotePipelineBackendExecution(broker, 8<<20))
		t.Cleanup(func() { projectService.adopt = nil })
		execSQL(`INSERT INTO projects(organization_id,name,slug) VALUES
(10,'Adoption fixture','adopt-git-fixture'),(10,'REST adoption fixture','adopt-rest-fixture');
INSERT INTO permissions(resource,action) VALUES ('projects','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions(role_id,permission_id)
SELECT r.id,p.id FROM roles r CROSS JOIN permissions p WHERE (r.organization_id,r.slug)=(10,'odcs-import-fixture')
AND (p.resource,p.action)=('projects','update') ON CONFLICT DO NOTHING;
INSERT INTO authorization_scoped_grants(organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10, actor.member_id,actor.api_key_id,r.id,'resource','projects',p.id FROM projects p
JOIN roles r ON (r.organization_id,r.slug)=(10,'odcs-import-fixture')
CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
WHERE p.organization_id=10 AND p.slug IN ('adopt-git-fixture','adopt-rest-fixture');`)
		body := func(repository, branch string) string {
			return fmt.Sprintf(`{"mode":"adopt_existing","data_source_slug":%q,"tracked_branch":%q,"pipeline_dir":%q,"expected_repository":%q}`,
				sourceSlug, branch, adoptionDirectory, repository)
		}
		call := func(transport mcpFixtureCall, token, repository string) string {
			return transport(token, "adopt_project_pipeline_backend", mcpODCSArguments(t, adoptionProject, "", "", body(repository, branch), nil), http.StatusOK)
		}
		before := contacts.Load()
		denial := call(modern, userToken, "https://mismatch.example.test/repository")
		require.Contains(t, denial, `"isError":true`, denial)
		require.Equal(t, before, contacts.Load())
		rotateDuringPreflight.Store(true)
		denial = execute(func() string { return call(modern, userToken, repostore.NormalizeRemoteURL(remote)) })
		require.Contains(t, denial, `"isError":true`, denial)
		require.Equal(t, before+1, contacts.Load())
		var unconfigured bool
		require.NoError(t, db.QueryRow(ctx, "SELECT pipeline_backend_data_source_id IS NULL FROM projects WHERE organization_id=10 AND slug=$1", adoptionProject).Scan(&unconfigured))
		require.True(t, unconfigured)
		applied := execute(func() string {
			return call(legacy, machineToken, repostore.NormalizeRemoteURL(remote))
		})
		require.Contains(t, mcpStructuredResult(t, applied), adoptionCommit)
		var count int
		require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM pipeline_specs s JOIN projects p ON p.id=s.project_id
WHERE p.organization_id=10 AND p.slug=$1 AND s.slug='adopted' AND s.deleted_at IS NULL`, adoptionProject).Scan(&count))
		require.Equal(t, 1, count)
		rest := execute(func() string {
			return request(t, http.MethodPut, "/organizations/first/projects/"+restProject+"/pipeline-backend", userToken,
				body(repostore.NormalizeRemoteURL(remote), restBranch), http.StatusOK)
		})
		require.Contains(t, rest, adoptionCommit)
		before = contacts.Load()
		denial = call(modern, userToken, repostore.NormalizeRemoteURL(remote))
		require.Contains(t, denial, `"isError":true`, denial)
		require.Equal(t, before, contacts.Load())
	})
}
