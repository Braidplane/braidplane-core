package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/cgi" //nolint:gosec // Synthetic Git HTTP backend on the pinned Go toolchain.
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	gitconnector "github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/executionrequests"
	"github.com/Braidplane/braidplane-core/postgres/projects"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/githubappsvc"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/pipelinewebhooksvc"
	"github.com/Braidplane/braidplane-core/service/projectssvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	"github.com/Braidplane/braidplane-core/service/worker/producer"
)

type githubFileReadProvider struct {
	githubappsvc.Provider
	mint func(int64, []int64) (githubappsvc.InstallationToken, error)
}

func (p *githubFileReadProvider) InstallationToken(_ context.Context, installation int64, repos []int64) (githubappsvc.InstallationToken, error) {
	if p.mint == nil {
		return githubappsvc.InstallationToken{}, githubappsvc.ErrInvalidInstall
	}
	return p.mint(installation, repos)
}

func checkDelegatedGitHubFileReads(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack,
	apps *githubappsvc.Service, provider *githubFileReadProvider, schemaJobs producer.DataSourceSchemaImportProducer,
	queries queriessvc.Service, queryExecutor *queriessvc.ConnectorExecutor,
	pipelines pipelinesvc.Service, queuedExecutor *queriessvc.ConnectorExecutor,
	branchExecutor *datasourcessvc.GitBranchExecutor, modern, compatibility mcpFixtureCall,
	projectService *projectBackendAdoptionFixture, pipelineStore pipelinesvc.PipelineStore,
	webhooks *pipelinewebhooksvc.Service, webhookCipher crypto.CredentialCipher,
	request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	const path = "/organizations/first/data-sources/github-schema-fixture"
	const repositoryID = int64(24038)
	const repository = "schema-owner/schema-fixture"
	const accessToken = "synthetic-github-contents-token"
	const fixtureRow = "qualified-managed-github-row"
	ctx := t.Context()
	tag, err := db.Exec(ctx, `INSERT INTO github_app_installations
		(organization_id,installation_id,account_id,account_login,account_type,repository_selection)
		VALUES (10,24039,24040,'schema-owner','Organization','selected') ON CONFLICT (organization_id) DO NOTHING`)
	require.NoError(t, err)
	var installationRow, installationID, accountID int64
	require.NoError(t, db.QueryRow(ctx, `SELECT id,installation_id,account_id FROM github_app_installations WHERE organization_id=10`).
		Scan(&installationRow, &installationID, &accountID))
	_, err = db.Exec(ctx, `INSERT INTO github_app_repositories (organization_id,installation_id,repository_id,full_name,owner_login,name)
		VALUES (10,$1,$2,$3,'schema-owner','schema-fixture')`, installationRow, repositoryID, repository)
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := db.Exec(ctx, `DELETE FROM github_app_repositories WHERE organization_id=10 AND repository_id=$1`, repositoryID)
		require.NoError(t, err)
		if tag.RowsAffected() == 1 {
			_, err := db.Exec(ctx, `DELETE FROM github_app_installations WHERE id=$1`, installationRow)
			require.NoError(t, err)
		}
	})
	credential, err := stack.Credentials.CreateStaticSecret(ctx, credentialssvc.CreateStaticSecretParams{
		Owner:          credentialssvc.CredentialOwner{OrgSlug: "first", DataSourceSlug: "github-schema-fixture"},
		CredentialType: credentialssvc.StaticCredentialTypeGit,
		PlaintextJSON:  []byte(`{"auth_type":"https","username":"x-access-token"}`),
	})
	require.NoError(t, err)
	_, err = db.Exec(ctx, `INSERT INTO data_sources (organization_id,credential_id,name,slug,type,is_active,config)
		SELECT 10,id,'Qualified managed GitHub source','github-schema-fixture','github',true,
			'{"repository":{"id":"24038","name":"schema-fixture","full_name":"schema-owner/schema-fixture","web_url":"https://github.com/schema-owner/schema-fixture"}}'
		FROM credentials WHERE organization_id=10 AND slug=$1`, credential.Slug)
	require.NoError(t, err)
	for name, statement := range map[string]string{
		"read":          `{"type":"git","operation":"read","path":"sample.csv","format":"csv"}`,
		"explicit-read": `{"type":"git","operation":"read","path":"sample.csv","format":"csv","branch":"provider-default"}`,
		"write":         `{"type":"git","operation":"write","path":"sample.csv","content":[{"id":"sample"}]}`,
	} {
		data, err := json.Marshal(map[string]string{"statement": statement})
		require.NoError(t, err)
		_, err = queries.Create(ctx, "first", "github-schema-fixture", model.SystemEventActor(), &queriessvc.CreateParams{Name: name, Data: data})
		require.NoError(t, err)
	}
	_, err = db.Exec(ctx, `
		INSERT INTO roles (organization_id,name,slug) VALUES (10,'GitHub schema fixture','github-schema-fixture');
		INSERT INTO permissions (resource,action) VALUES ('datasources','update'),('queries','execute') ON CONFLICT DO NOTHING;
		INSERT INTO role_permissions (role_id,permission_id) SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
			WHERE r.organization_id=10 AND r.slug='github-schema-fixture' AND (p.resource,p.action) IN (('datasources','update'),('queries','execute'));
		INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
			SELECT 10,actor.member_id,actor.api_key_id,r.id,'resource','datasources',ds.id FROM data_sources ds
			JOIN roles r ON r.organization_id=ds.organization_id AND r.slug='github-schema-fixture'
			CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
			WHERE ds.organization_id=10 AND ds.slug='github-schema-fixture';
		INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
			SELECT 10,actor.member_id,actor.api_key_id,r.id,'resource','queries',q.id FROM queries q JOIN data_sources ds ON q.data_source_id=ds.id
			JOIN roles r ON r.organization_id=ds.organization_id AND r.slug='github-schema-fixture'
			CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
			WHERE ds.organization_id=10 AND ds.slug='github-schema-fixture'`)
	require.NoError(t, err)
	t.Run("saved write denied before mint", func(t *testing.T) {
		provider.mint = func(int64, []int64) (githubappsvc.InstallationToken, error) {
			t.Error("delegated saved write requested an App token")
			return githubappsvc.InstallationToken{}, githubappsvc.ErrInvalidInstall
		}
		t.Cleanup(func() { provider.mint = nil })
		request(t, http.MethodPost, path+"/queries/write/execute", issueToken(t, false), "{}", http.StatusForbidden)
	})

	root := t.TempDir()
	syntheticRepo := filepath.Join(root, "fixture.git")
	require.NoError(t, os.Mkdir(syntheticRepo, 0o700))
	gitPath, err := exec.LookPath("git")
	require.NoError(t, err)
	runGit := func(args ...string) {
		t.Helper()
		cmd := exec.CommandContext(ctx, gitPath, args...)
		cmd.Dir, cmd.Env = syntheticRepo, repostore.SanitizedGitEnv(os.Environ(), nil)
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", output)
	}
	runGit("init", "--initial-branch=provider-default")
	runGit("config", "user.name", "Fixture")
	runGit("config", "user.email", "fixture@example.test")
	require.NoError(t, os.WriteFile(filepath.Join(syntheticRepo, "sample.csv"), []byte("qualified_github_field\n"+fixtureRow+"\n"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(syntheticRepo, "sample-1.csv"), []byte("qualified_github_field\n"+fixtureRow+"\n"), 0o600))
	runGit("add", "sample.csv", "sample-1.csv")
	runGit("commit", "--no-gpg-sign", "-m", "seed fixture")
	logger := slog.New(slog.DiscardHandler)
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	dispatch := make(proposalDispatchFixture, 1)
	broker, err := executionbroker.New(stack.Txm, cipher, dispatch, 10*time.Second, nil, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	*queryExecutor = broker
	*queuedExecutor = broker
	t.Cleanup(func() {
		*queryExecutor, *queuedExecutor = nil, nil
		require.NoError(t, broker.Close())
	})
	service, err := datasourcessvc.New(stack.Txm, stack.Repo, stack.SchemaRepo, nil, stack.Credentials,
		apps, datasourcessvc.NewNoopGitLabWebhookManager(), stack.Admission, nil,
		eventtest.NewProducer(nil), schemaJobs, datasourcessvc.ServiceConfig{SchemaIntrospectionExecutor: broker})
	require.NoError(t, err)
	worker := consumer.NewDataSourceSchemaImportWorker(service, logger)
	executorPool := proposalExecutorPool(t, db)
	executorDB := postgres.NewTransactionManager(executorPool)
	seedQueuedReadPipeline(t, db, 9721, model.DataSourceTypeGithub, "github", "github-schema-fixture", "git", queuedGitReadStatement)
	pipelineWorker := consumer.NewPipelineRunExecutionWorker(pipelines, logger)
	replay := newQueuedReadReplayFixture(t, db, webhooks, webhookCipher, 9721, "github", "git", replayGitReadStatement)

	for _, tc := range []struct {
		name, change     string
		machine          bool
		mints, discovery int32
		savedStatus      int
		pipeline, replay bool
	}{
		{name: "schema allowed refresh", machine: true, mints: 1, discovery: 1},
		{name: "schema installation replaced before token mint", change: "replace"},
		{name: "schema revoked during mint", change: "mint", mints: 1},
		{name: "schema repository removed after handoff", change: "remove", mints: 1},
		{name: "schema token expired after handoff", change: "expiry", mints: 1},
		{name: "schema revoked between discovery and fetch", change: "discover", mints: 1, discovery: 1},
		{name: "schema truncated provider response", change: "partial", mints: 1, discovery: 1},
		{name: "saved allowed with provider default branch", mints: 1, discovery: 1, savedStatus: http.StatusOK},
		{name: "saved explicit branch without default", change: "explicit", machine: true, mints: 1, discovery: 1, savedStatus: http.StatusOK},
		{name: "saved credential changed after handoff", change: "credential", mints: 1, savedStatus: http.StatusForbidden},
		{name: "saved installation replaced after handoff", change: "replace", mints: 1, savedStatus: http.StatusForbidden},
		{name: "saved repository removed after handoff", change: "remove", mints: 1, savedStatus: http.StatusForbidden},
		{name: "saved token expired after handoff", change: "expiry", mints: 1, savedStatus: http.StatusForbidden},
		{name: "saved revoked during mint", change: "mint", mints: 1, savedStatus: http.StatusForbidden},
		{name: "saved revoked between discovery and fetch", change: "discover", mints: 1, discovery: 1, savedStatus: http.StatusForbidden},
		{name: "saved revoked during fetch response", change: "fetch", mints: 1, discovery: 1, savedStatus: http.StatusForbidden},
		{name: "saved truncated provider response", change: "partial", mints: 1, discovery: 1, savedStatus: http.StatusUnprocessableEntity},
		{name: "saved statement changed after handoff", change: "statement", mints: 1, savedStatus: http.StatusForbidden},
		{name: "queued Github user read", pipeline: true, mints: 1, discovery: 1},
		{name: "queued Github machine read", pipeline: true, machine: true, mints: 1, discovery: 1},
		{name: "queued Github retained file", pipeline: true, change: "retained-file", mints: 1, discovery: 1},
		{name: "queued Github repository removed before mint", pipeline: true, change: "pre-mint-remove"},
		{name: "queued Github installation changed during mint", pipeline: true, change: "mint-replace", mints: 1},
		{name: "queued Github installation changed after handoff", pipeline: true, change: "replace", mints: 1},
		{name: "queued Github token expired after handoff", pipeline: true, change: "expiry", mints: 1},
		{name: "queued Github repository removed before fetch", pipeline: true, change: "discover-remove", mints: 1, discovery: 1},
		{name: "queued Github revoked during fetch response", pipeline: true, change: "fetch", mints: 1, discovery: 1},
		{name: "queued Github truncated provider response", pipeline: true, change: "partial", mints: 1, discovery: 1},
		{name: "replay Github user read", pipeline: true, replay: true, mints: 1, discovery: 1},
		{name: "replay Github machine read", pipeline: true, replay: true, machine: true, mints: 1, discovery: 1},
		{name: "replay Github retained file", pipeline: true, replay: true, machine: true, change: "retained-file", mints: 1, discovery: 1},
		{name: "replay Github trigger permission lost after handoff", pipeline: true, replay: true, change: "lost-trigger", mints: 1},
		{name: "replay Github installation changed after handoff", pipeline: true, replay: true, change: "replace", mints: 1},
		{name: "replay Github envelope replaced before fetch", pipeline: true, replay: true, change: "envelope", mints: 1, discovery: 1},
		{name: "replay Github revoked during fetch response", pipeline: true, replay: true, change: "fetch", mints: 1, discovery: 1},
		{name: "replay Github truncated provider response", pipeline: true, replay: true, change: "partial", mints: 1, discovery: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.change == "retained-file" && runtime.GOOS != "linux" {
				t.Skip("retained Git files require Linux process limits")
			}
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			runSlug := strings.ReplaceAll(strings.ToLower(tc.name), " ", "-")
			token := issueToken(t, tc.machine)
			branch := "provider-default"
			querySlug := "read"
			if tc.change == "explicit" {
				branch, querySlug = "", "explicit-read"
			}
			revoke := func() {
				_, err := db.Exec(ctx, `UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp()
					WHERE credential_hash=$1`, oauthflow.HashState(token))
				assert.NoError(t, err)
			}
			removeRepository := func() error {
				_, err := db.Exec(ctx, "UPDATE github_app_repositories SET removed_at=clock_timestamp() WHERE organization_id=10 AND repository_id=$1", repositoryID)
				return err
			}
			replaceInstallation := func() error {
				_, err := db.Exec(ctx, "UPDATE github_app_installations SET installation_id=$1 WHERE id=$2", installationID+10000, installationRow)
				return err
			}
			var mints, discovery, uploads, packs atomic.Int32
			provider.mint = func(installation int64, repos []int64) (githubappsvc.InstallationToken, error) {
				mints.Add(1)
				assert.Equal(t, installationID, installation)
				assert.Equal(t, []int64{repositoryID}, repos)
				if tc.change == "mint" {
					revoke()
				}
				if tc.change == "mint-replace" {
					if err := replaceInstallation(); err != nil {
						return githubappsvc.InstallationToken{}, err
					}
				}
				return githubappsvc.InstallationToken{
					Token: accessToken, ExpiresAt: time.Now().Add(time.Hour), ContentsPermission: "read",
					RepositoryID: repositoryID, RepositoryName: repository, RepositoryDefaultBranch: branch,
				}, nil
			}
			t.Cleanup(func() { provider.mint = nil })
			backend := &cgi.Handler{
				Path: gitPath, Args: []string{"http-backend"},
				Env: []string{"GIT_PROJECT_ROOT=" + root, "GIT_HTTP_EXPORT_ALL=1", "REMOTE_USER=fixture"},
			}
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				user, password, ok := r.BasicAuth()
				assert.True(t, ok)
				assert.Equal(t, "x-access-token", user)
				assert.Equal(t, accessToken, password)
				switch r.URL.RequestURI() {
				case "/fixture.git/info/refs?service=git-upload-pack":
					discovery.Add(1)
					if tc.change == "discover" {
						revoke()
					}
					if tc.change == "discover-remove" {
						assert.NoError(t, removeRepository())
					}
					if tc.change == "envelope" {
						assert.NoError(t, replay.invalidateEnvelope(ctx, runSlug))
					}
				case "/fixture.git/git-upload-pack":
					uploads.Add(1)
					if tc.change == "fetch" {
						complete := httptest.NewRecorder()
						backend.ServeHTTP(complete, r)
						assert.Equal(t, http.StatusOK, complete.Code)
						if bytes.Contains(complete.Body.Bytes(), []byte("PACK")) {
							packs.Add(1)
							revoke()
						}
						w.Header().Set("Content-Type", complete.Header().Get("Content-Type"))
						w.WriteHeader(complete.Code)
						_, _ = w.Write(complete.Body.Bytes())
						return
					}
					if tc.change == "partial" {
						w.Header().Set("Content-Type", "application/x-git-upload-pack-result")
						w.Header().Set("Content-Length", "64")
						_, _ = w.Write([]byte("0008NAK\n"))
						return
					}
				default:
					t.Errorf("unexpected Git provider request %s", r.URL.RequestURI())
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				backend.ServeHTTP(w, r)
			}))
			t.Cleanup(server.Close)
			previous := http.DefaultTransport
			http.DefaultTransport = server.Client().Transport
			t.Cleanup(func() { http.DefaultTransport = previous })
			isolated, err := executionbroker.New(executorDB, cipher, dispatch, 10*time.Second,
				connector.NewConnectorWithTransportPolicy(func(ctx context.Context, kind model.DataSourceType, raw, creds []byte) (connector.Connector, error) {
					var config gitconnector.Config
					if err := json.Unmarshal(raw, &config); err != nil {
						return nil, err
					}
					if kind != model.DataSourceTypeGithub || config.RepoURL != "https://github.com/"+repository+".git" || config.DefaultBranch != branch {
						return nil, xerror.Unexpected().Detail("unexpected managed GitHub fixture destination or branch")
					}
					var credentials gitconnector.Credentials
					if err := json.Unmarshal(creds, &credentials); err != nil {
						return nil, err
					}
					config.RepoURL, config.AllowPrivateHosts = server.URL+"/fixture.git", true
					return gitconnector.New(ctx, config, credentials)
				}, true), logger, testutil.FakeOperationAdmission{})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, isolated.Close()) })

			cache := func() (string, string) {
				t.Helper()
				var schema, status string
				require.NoError(t, db.QueryRow(ctx, `SELECT coalesce(sm.schema_data::text,''), ds.schema_import_status
					FROM data_sources ds LEFT JOIN schema_metadata sm ON sm.data_source_id=ds.id
					WHERE ds.organization_id=10 AND ds.slug='github-schema-fixture'`).Scan(&schema, &status))
				return schema, status
			}
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				switch tc.change {
				case "replace", "mint-replace":
					_, err := db.Exec(ctx, `UPDATE github_app_installations SET installation_id=$1 WHERE id=$2`, installationID, installationRow)
					require.NoError(t, err)
				case "remove", "pre-mint-remove", "discover-remove":
					_, err := db.Exec(ctx, "UPDATE github_app_repositories SET removed_at=NULL WHERE organization_id=10 AND repository_id=$1", repositoryID)
					require.NoError(t, err)
				}
			})
			saved := tc.savedStatus != 0
			needsDispatch := tc.change != "mint" && tc.change != "mint-replace" && tc.change != "pre-mint-remove" &&
				(tc.change != "replace" || saved || tc.pipeline)
			processed := make(chan error, 1)
			if needsDispatch {
				go func() {
					select {
					case id := <-dispatch:
						if err := waitForFixtureExecution(ctx, db, id.String()); err != nil {
							processed <- err
							return
						}
						var kind string
						if err := db.QueryRow(ctx, "SELECT kind FROM execution_requests WHERE id=$1", id.String()).Scan(&kind); err != nil {
							processed <- err
							return
						}
						switch {
						case saved:
							assert.Equal(t, "delegated_github_saved_query", kind)
							var gotInstallation, gotAccount int64
							if err := db.QueryRow(ctx, "SELECT github_installation_id,github_account_id FROM execution_saved_query_targets WHERE request_id=$1", id.String()).
								Scan(&gotInstallation, &gotAccount); err != nil {
								processed <- err
								return
							}
							assert.Equal(t, installationID, gotInstallation)
							assert.Equal(t, accountID, gotAccount)
						case tc.pipeline:
							assert.Equal(t, "delegated_pipeline_github_read", kind)
							var gotInstallation, gotAccount int64
							if err := db.QueryRow(ctx, "SELECT github_installation_id,github_account_id FROM execution_pipeline_connector_targets WHERE request_id=$1", id.String()).
								Scan(&gotInstallation, &gotAccount); err != nil {
								processed <- err
								return
							}
							assert.Equal(t, installationID, gotInstallation)
							assert.Equal(t, accountID, gotAccount)
						default:
							assert.Equal(t, "delegated_github_schema_introspection", kind)
						}
						var err error
						if tc.replay {
							bound, err := replay.checkHandoff(ctx, id.String(), runSlug)
							if err != nil {
								processed <- err
								return
							}
							assert.True(t, bound, "executor request must bind the retained replay")
						}
						switch tc.change {
						case "lost-trigger":
							err = replay.dropTriggerPermission(t, ctx)
						case "remove":
							err = removeRepository()
						case "expiry":
							switch {
							case saved:
								_, err = db.Exec(ctx, "UPDATE execution_saved_query_targets SET github_token_expires_at=clock_timestamp() WHERE request_id=$1", id.String())
							case tc.pipeline:
								_, err = db.Exec(ctx, "UPDATE execution_pipeline_connector_targets SET github_token_expires_at=clock_timestamp() WHERE request_id=$1", id.String())
							default:
								_, err = db.Exec(ctx, "UPDATE execution_schema_targets SET github_token_expires_at=clock_timestamp() WHERE request_id=$1", id.String())
							}
						case "replace":
							err = replaceInstallation()
						case "credential":
							_, err = db.Exec(ctx, "UPDATE credentials SET updated_at=clock_timestamp() WHERE organization_id=10 AND slug=$1", credential.Slug)
						case "statement":
							_, err = db.Exec(ctx, `UPDATE queries q SET data=jsonb_build_object('statement',$1::text) FROM data_sources ds
								WHERE q.data_source_id=ds.id AND ds.organization_id=10 AND ds.slug='github-schema-fixture' AND q.slug='read'`,
								`{"type":"git","operation":"read","path":"other.csv","format":"csv"}`)
						}
						if err == nil {
							_, err = isolated.Process(ctx, id)
						}
						if err == nil && tc.pipeline {
							var sealed bool
							err = db.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM retained_file_streams WHERE request_id=$1 AND sealed)", id.String()).Scan(&sealed)
							assert.Equal(t, tc.change == "retained-file", sealed)
						}
						processed <- err
					case <-ctx.Done():
						processed <- ctx.Err()
					}
				}()
			}
			switch {
			case saved:
				history := func() int {
					t.Helper()
					var count int
					require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM query_executions e JOIN queries q ON q.id=e.query_id
						JOIN data_sources ds ON ds.id=q.data_source_id WHERE ds.organization_id=10 AND ds.slug='github-schema-fixture'`).Scan(&count))
					return count
				}
				before := history()
				body := request(t, http.MethodPost, path+"/queries/"+querySlug+"/execute", token, "{}", tc.savedStatus)
				if tc.savedStatus == http.StatusOK {
					require.Contains(t, body, fixtureRow)
					require.Equal(t, before+1, history())
				} else {
					require.NotContains(t, body, fixtureRow)
					require.Equal(t, before, history())
				}
				require.NotContains(t, body, accessToken)
			case tc.pipeline:
				const pipelinePath = "/organizations/first/projects/visible/environments/queued-github-qa/pipelines/queued-github-read:execute"
				queryID := int64(9721)
				if tc.replay {
					queryID += 100
				}
				history := func() int {
					t.Helper()
					var count int
					require.NoError(t, db.QueryRow(ctx, "SELECT count(*) FROM query_executions WHERE query_id=$1", queryID).Scan(&count))
					return count
				}
				before := history()
				if tc.change == "retained-file" {
					_, err := db.Exec(ctx, `UPDATE queries SET data=jsonb_set(data,'{statement}',to_jsonb(replace(data->>'statement','"csv"','"file"'))) WHERE id=$1`, queryID)
					require.NoError(t, err)
					t.Cleanup(func() {
						_, err := db.Exec(context.WithoutCancel(ctx), `UPDATE queries SET data=jsonb_set(data,'{statement}',to_jsonb(replace(data->>'statement','"file"','"csv"'))) WHERE id=$1`, queryID)
						require.NoError(t, err)
					})
				}
				if tc.replay {
					job := replay.enqueue(t, runSlug, token, false, request)
					require.NotContains(t, string(job.EncodedArgs), accessToken)
					workErr := replay.worker.Work(ctx, job)
					wantHistory := before
					wantError, wantStatus := error(authorization.ErrQueuedAuthorityLost), "canceled"
					switch tc.change {
					case "", "retained-file":
						wantError, wantStatus = nil, "succeeded"
						wantHistory++
					case "envelope":
						wantError = authorization.ErrQueuedDelegationDenied
					case "partial":
						wantError, wantStatus = nil, "failed"
					}
					timeline := replay.checkOutcome(t, job, workErr, wantError, wantStatus)
					require.NotContains(t, timeline, accessToken)
					require.Equal(t, wantHistory, history())
					break
				}
				request(t, http.MethodPost, pipelinePath, token, `{"run_slug":"`+runSlug+`"}`, http.StatusAccepted)
				job := &river.Job[jobs.PipelineRunExecutionArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
				require.NoError(t, db.QueryRow(ctx, `UPDATE river_job j SET state='running' FROM pipeline_runs run
WHERE run.worker_job_id=j.id AND run.project_environment_id=9721 AND run.run_slug=$1 RETURNING j.id,j.args,j.queue`, runSlug).
					Scan(&job.ID, &job.EncodedArgs, &job.Queue))
				require.Equal(t, jobs.DelegatedPipelineRunQueue, job.Queue)
				require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
				require.NotContains(t, string(job.EncodedArgs), accessToken)
				if tc.change == "pre-mint-remove" {
					require.NoError(t, removeRepository())
				}
				workErr := pipelineWorker.Work(ctx, job)
				var status, timeline string
				require.NoError(t, db.QueryRow(ctx, `SELECT status,timeline::text FROM pipeline_runs WHERE project_environment_id=9721 AND run_slug=$1`, runSlug).
					Scan(&status, &timeline))
				require.NotContains(t, timeline, accessToken)
				switch tc.change {
				case "", "retained-file":
					require.NoError(t, workErr)
					require.Equal(t, "succeeded", status, timeline)
					require.Equal(t, before+1, history())
				case "partial":
					require.NoError(t, workErr)
					require.Equal(t, "failed", status, timeline)
					require.NotContains(t, timeline, fixtureRow)
					require.Equal(t, before, history())
				default:
					require.ErrorIs(t, workErr, authorization.ErrQueuedAuthorityLost)
					require.Equal(t, "canceled", status, timeline)
					require.NotContains(t, timeline, fixtureRow)
					require.Equal(t, before, history())
				}
			default:
				before, _ := cache()
				request(t, http.MethodPost, path+"/schema", token, "", http.StatusAccepted)
				job := &river.Job[jobs.DataSourceSchemaImportArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
				require.NoError(t, db.QueryRow(ctx, `SELECT j.id,j.args,j.queue FROM river_job j JOIN data_sources d ON j.args->>'attempt_id'=d.schema_import_attempt_id
					WHERE j.kind='data_source_schema_import' AND d.organization_id=10 AND d.slug='github-schema-fixture'`).Scan(&job.ID, &job.EncodedArgs, &job.Queue))
				require.Equal(t, jobs.DelegatedDataSourceSchemaImportQueue, job.Queue)
				require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
				require.Equal(t, &model.GitHubFileReadBinding{InstallationID: installationID, AccountID: accountID}, job.Args.Provider.GitHub)
				require.NotContains(t, string(job.EncodedArgs), accessToken)
				if tc.change == "replace" {
					require.NoError(t, replaceInstallation())
				}
				err := worker.Work(ctx, job)
				after, status := cache()
				switch tc.change {
				case "":
					require.NoError(t, err)
					require.Equal(t, "ready", status)
					require.Contains(t, after, "qualified_github_field")
				case "partial":
					require.NoError(t, err)
					require.Equal(t, "failed", status)
					require.Equal(t, before, after)
				default:
					require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
					require.Equal(t, "failed", status)
					require.Equal(t, before, after)
				}
			}
			if needsDispatch {
				require.NoError(t, <-processed)
			}
			require.Equal(t, tc.mints, mints.Load())
			require.Equal(t, tc.discovery, discovery.Load())
			switch tc.change {
			case "", "explicit", "retained-file":
				require.Positive(t, uploads.Load())
			case "partial":
				require.EqualValues(t, 1, uploads.Load())
			case "fetch":
				require.EqualValues(t, 1, packs.Load())
			default:
				require.Zero(t, uploads.Load())
			}
		})
	}

	t.Run("repository selection", func(t *testing.T) {
		grantRepositorySelectionRead(t, ctx, db, "github-schema-fixture")
		var mints, requests atomic.Int32
		provider.mint = func(installation int64, repos []int64) (githubappsvc.InstallationToken, error) {
			mints.Add(1)
			assert.Equal(t, installationID, installation)
			assert.Equal(t, []int64{repositoryID}, repos)
			return githubappsvc.InstallationToken{
				Token: accessToken, ExpiresAt: time.Now().Add(time.Hour), ContentsPermission: "read",
				RepositoryID: repositoryID, RepositoryName: repository, RepositoryDefaultBranch: "provider-default",
			}, nil
		}
		t.Cleanup(func() { provider.mint = nil })
		backend := &cgi.Handler{
			Path: gitPath, Args: []string{"http-backend"},
			Env: []string{"GIT_PROJECT_ROOT=" + root, "GIT_HTTP_EXPORT_ALL=1", "REMOTE_USER=fixture"},
		}
		handler := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			login, secret, ok := r.BasicAuth()
			assert.True(t, ok)
			assert.Equal(t, "x-access-token", login)
			assert.Equal(t, accessToken, secret)
			requests.Add(1)
			backend.ServeHTTP(w, r)
		}))
		t.Cleanup(handler.Close)
		previous := http.DefaultTransport
		http.DefaultTransport = handler.Client().Transport
		t.Cleanup(func() { http.DefaultTransport = previous })
		isolated, err := executionbroker.New(executorDB, cipher, dispatch, 6*time.Second,
			connector.NewConnectorWithTransportPolicy(func(ctx context.Context, kind model.DataSourceType, raw, creds []byte) (connector.Connector, error) {
				var config gitconnector.Config
				var credentials gitconnector.Credentials
				if err := json.Unmarshal(raw, &config); err != nil {
					return nil, err
				}
				if err := json.Unmarshal(creds, &credentials); err != nil {
					return nil, err
				}
				assert.Equal(t, model.DataSourceTypeGithub, kind)
				assert.Equal(t, "https://github.com/"+repository+".git", config.RepoURL)
				config.RepoURL, config.AllowPrivateHosts = handler.URL+"/fixture.git", true
				return gitconnector.New(ctx, config, credentials)
			}, true), logger, testutil.FakeOperationAdmission{})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, isolated.Close()) })
		*branchExecutor = broker
		t.Cleanup(func() { *branchExecutor = nil })
		const tool = "select_data_source_provider_repository"
		const args = `{"path":{"ds_slug":"github-schema-fixture"},"body":{"repository_id":"24038"}}`
		for _, principal := range []struct {
			token string
			call  mcpFixtureCall
		}{{issueToken(t, false), modern}, {issueToken(t, true), compatibility}} {
			result := mcpStructuredResult(t, verifyRepositorySelectionProbe(t, ctx, db, dispatch, isolated, func() string {
				return principal.call(principal.token, tool, args, http.StatusOK)
			}))
			require.Contains(t, result, `"full_name":"schema-owner/schema-fixture"`)
			require.Contains(t, result, `"is_active":true`)
			require.NotContains(t, result, accessToken)
		}
		require.EqualValues(t, 2, mints.Load())
		require.GreaterOrEqual(t, requests.Load(), int32(2))
	})

	t.Run("managed GitHub backend adoption", func(t *testing.T) {
		const source = "github-schema-fixture"
		const botID = int64(24100)
		const commit = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		ctx := t.Context()
		projectSlugs := []string{"github-adopt-rest", "github-adopt-modern", "github-adopt-legacy"}
		_, err := db.Exec(ctx, "INSERT INTO projects(organization_id,name,slug) SELECT 10,slug,slug FROM unnest($1::text[]) slug", projectSlugs)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(ctx), "DELETE FROM projects WHERE organization_id=10 AND slug=ANY($1)", projectSlugs)
			require.NoError(t, err)
		})
		_, err = db.Exec(ctx, `
INSERT INTO permissions(resource,action) VALUES ('projects','update'),('datasources','read'),('pipelines','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions(role_id,permission_id)
SELECT r.id,p.id FROM roles r CROSS JOIN permissions p WHERE (r.organization_id,r.slug)=(10,'github-schema-fixture')
AND (p.resource,p.action) IN (('projects','update'),('datasources','read')) ON CONFLICT DO NOTHING;
UPDATE data_sources SET is_active=true, read_only=false WHERE organization_id=10 AND slug='github-schema-fixture';`)
		require.NoError(t, err)
		_, err = db.Exec(ctx, `
INSERT INTO authorization_scoped_grants(organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10,actor.member_id,actor.api_key_id,r.id,'resource','projects',p.id FROM projects p
JOIN roles r ON (r.organization_id,r.slug)=(10,'github-schema-fixture')
CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
WHERE p.organization_id=10 AND p.slug=ANY($1);`, projectSlugs)
		require.NoError(t, err)

		var validWriter, removeDuringSnapshot bool
		var mints, snapshots int
		var rejectedRequest pipelinegit.RemoteSourceRequest
		var changeProjectDuringSnapshot func() error
		provider.mint = func(id int64, repos []int64) (githubappsvc.InstallationToken, error) {
			mints++
			assert.Equal(t, installationID, id)
			assert.Equal(t, []int64{repositoryID}, repos)
			token := githubappsvc.InstallationToken{
				Token: accessToken, ExpiresAt: time.Now().Add(time.Hour), ContentsPermission: "read",
				AppID: 1, InstallationID: installationID, AccountID: accountID,
				RepositoryID: repositoryID, RepositoryName: repository, RepositoryDefaultBranch: "provider-default",
			}
			if validWriter {
				token.PrincipalID, token.PrincipalLogin = botID, "fixture[bot]"
			}
			return token, nil
		}
		t.Cleanup(func() { provider.mint = nil })
		normalized := "github.com/" + repository
		setRemoved := func(removed bool) error {
			_, err := db.Exec(ctx, `UPDATE github_app_repositories
SET removed_at=CASE WHEN $1::bool THEN clock_timestamp() ELSE NULL END WHERE organization_id=10 AND repository_id=$2`, removed, repositoryID)
			return err
		}
		executor := projectBackendSnapshotFunc(func(checkCtx context.Context, req pipelinegit.RemoteSourceRequest) (*pipelinegit.RemoteSourceSnapshot, error) {
			if err := providercall.Check(checkCtx); err != nil {
				return nil, err
			}
			snapshots++
			assert.Equal(t, datasourcessvc.AdoptPipelineBackendOperation, req.Delegated.Git.GitOperation())
			assert.NotNil(t, req.Auth.GitHubFileRead)
			assert.Nil(t, req.Auth.GitHubProposalAuthority)
			if removeDuringSnapshot {
				removeDuringSnapshot = false
				rejectedRequest = req
				if err := setRemoved(true); err != nil {
					return nil, err
				}
			}
			if changeProjectDuringSnapshot != nil {
				rejectedRequest = req
				mutate := changeProjectDuringSnapshot
				changeProjectDuringSnapshot = nil
				if err := mutate(); err != nil {
					return nil, err
				}
			}
			ref := "refs/heads/" + req.Branch
			lastCommit := commit
			return &pipelinegit.RemoteSourceSnapshot{SourceRepo: &normalized, SourceRef: &ref, LastAppliedCommit: &lastCommit}, nil
		})
		projectService.adopt = projectssvc.New(stack.Txm, projects.NewRepository(), nil, nil, service,
			pipelineStore, nil, nil, nil, projectssvc.WithRemotePipelineBackendExecution(executor, 8<<20))
		t.Cleanup(func() { projectService.adopt = nil })
		user, machine := issueToken(t, false), issueToken(t, true)
		payload := func(branch string) string {
			return fmt.Sprintf(`{"mode":"adopt_existing","data_source_slug":%q,"tracked_branch":%q,"pipeline_dir":"pipelines","expected_repository":%q}`, source, branch, normalized)
		}
		mcp := func(call mcpFixtureCall, token, project string) string {
			return call(token, "adopt_project_pipeline_backend", mcpODCSArguments(t, project, "", "", payload(project), nil), http.StatusOK)
		}

		requireMCPErrorCode(t, mcp(modern, user, projectSlugs[1]), "AUTH_FORBIDDEN")
		require.Equal(t, 1, mints)
		require.Zero(t, snapshots)
		validWriter, removeDuringSnapshot = true, true
		requireMCPErrorCode(t, mcp(modern, user, projectSlugs[1]), "AUTH_FORBIDDEN")
		require.Equal(t, 2, mints)
		require.Equal(t, 1, snapshots)
		var untouched bool
		require.NoError(t, db.QueryRow(ctx, "SELECT pipeline_backend_data_source_id IS NULL FROM projects WHERE organization_id=10 AND slug=$1", projectSlugs[1]).Scan(&untouched))
		require.True(t, untouched)

		binding := rejectedRequest.Delegated
		require.NotNil(t, binding)
		credentialSlug, revision, valid := strings.Cut(rejectedRequest.Auth.CredentialReference, "/")
		require.True(t, valid)
		updatedAt, err := time.Parse(time.RFC3339Nano, revision)
		require.NoError(t, err)
		id := uuid.New()
		deadline := time.Now().Add(time.Minute)
		executions := executionrequests.New()
		require.NoError(t, executions.Create(ctx, db, executionrequests.Request{
			ID: id, OrganizationSlug: "first", Kind: "delegated_odcs_source_snapshot",
			RequestCiphertext: []byte("synthetic"), DeadlineAt: deadline,
		}, deadline))
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(ctx), "DELETE FROM execution_requests WHERE id=$1", id)
			require.NoError(t, err)
		})
		target := executionrequests.ProjectGitSourceTarget{
			Project: binding.Project, ProjectTarget: binding.ProjectGrant.TargetID,
			Repository: binding.Repository, Branch: binding.Branch, PipelineDir: binding.PipelineDir,
			GitBranchTarget: executionrequests.GitBranchTarget{
				RequestID: id, Operation: binding.Git.GitOperation(), Source: binding.Source, SourceType: model.DataSourceTypeGithub,
				Config: binding.Git.Config, ConnectionRevision: binding.Git.Revision, Authority: binding.Git.Authorization,
				Credential: credentialSlug, CredentialUpdatedAt: updatedAt, GitHubBinding: rejectedRequest.Auth.GitHubFileRead.Binding,
				GitHubTokenExpiresAt: rejectedRequest.Auth.GitHubFileRead.Token.ExpiresAt,
			},
		}
		bound, err := executions.BindDelegatedProjectGitSource(ctx, db, target)
		require.NoError(t, err)
		require.False(t, bound)
		require.NoError(t, setRemoved(false))
		bound, err = executions.BindDelegatedProjectGitSource(ctx, db, target)
		require.NoError(t, err)
		require.True(t, bound)
		claim, claimed, err := executions.Claim(ctx, executorPool, id)
		require.NoError(t, err)
		require.True(t, claimed)
		checkClaim := func() executionrequests.ProjectGitSourceAuthorization {
			t.Helper()
			operation := datasourcessvc.AdoptPipelineBackendOperation
			facts, err := executions.ClaimedProjectGitSourceAuthorization(ctx, executorPool, id, claim.ClaimToken,
				authorization.DelegationScopeKey(authorization.SourceDelegatedUser, operation),
				authorization.DelegationScopeKey(authorization.SourceDelegatedMachine, operation),
				binding.PipelineDir, "projects:update")
			require.NoError(t, err)
			return facts
		}
		require.Equal(t, binding.ProjectGrant.TargetID, checkClaim().Project.TargetID)
		require.NoError(t, setRemoved(true))
		require.Empty(t, checkClaim().Project.TargetID)
		require.NoError(t, setRemoved(false))

		for _, raw := range []string{
			request(t, http.MethodPut, "/organizations/first/projects/"+projectSlugs[0]+"/pipeline-backend", user, payload(projectSlugs[0]), http.StatusOK),
			mcpStructuredResult(t, mcp(modern, user, projectSlugs[1])),
			mcpStructuredResult(t, mcp(compatibility, machine, projectSlugs[2])),
		} {
			require.Contains(t, raw, commit)
			require.NotContains(t, raw, accessToken)
		}
		var authorities int
		require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM pipeline_proposal_authorities a
JOIN projects p ON p.id=a.project_id AND p.organization_id=a.organization_id
WHERE p.organization_id=10 AND p.slug=ANY($1) AND a.provider_repository_id=$2 AND a.executing_principal_id=$3
AND a.authority_source='github_app_installation' AND a.revoked_at IS NULL`,
			projectSlugs, strconv.FormatInt(repositoryID, 10), strconv.FormatInt(botID, 10)).Scan(&authorities))
		require.Equal(t, 3, authorities)
		require.Equal(t, 4, snapshots)
		require.Equal(t, 5, mints)

		t.Run("replacement matches the project revision through dispatch and commit", func(t *testing.T) {
			project := projectSlugs[1]
			projectRoute := "/organizations/first/projects/" + project
			const priorSource = "github-adopt-prior-git"
			priorCredential, err := stack.Credentials.CreateStaticSecret(ctx, credentialssvc.CreateStaticSecretParams{
				Owner:          credentialssvc.CredentialOwner{OrgSlug: "first", DataSourceSlug: priorSource},
				CredentialType: credentialssvc.StaticCredentialTypeGit,
				PlaintextJSON:  []byte(`{"auth_type":"https","username":"fixture","password":"synthetic"}`),
			})
			require.NoError(t, err)
			var priorSourceID int64
			require.NoError(t, db.QueryRow(ctx, `INSERT INTO data_sources (organization_id,credential_id,name,slug,type,is_active,config)
SELECT 10,id,'Previous backend Git source',$2,'git',true,'{"repo_url":"https://git.example.test/local.git"}'
FROM credentials WHERE organization_id=10 AND slug=$1 RETURNING id`, priorCredential.Slug, priorSource).Scan(&priorSourceID))
			t.Cleanup(func() {
				cleanup := context.WithoutCancel(ctx)
				_, err := db.Exec(cleanup, "UPDATE projects SET pipeline_backend_data_source_id=NULL WHERE organization_id=10 AND slug=$1 AND pipeline_backend_data_source_id=$2", project, priorSourceID)
				require.NoError(t, err)
				_, err = db.Exec(cleanup, "DELETE FROM data_sources WHERE organization_id=10 AND id=$1", priorSourceID)
				require.NoError(t, err)
				_, err = db.Exec(cleanup, "DELETE FROM credentials WHERE organization_id=10 AND slug=$1", priorCredential.Slug)
				require.NoError(t, err)
			})
			tag, err := db.Exec(ctx, `UPDATE projects SET pipeline_backend_data_source_id=$2,pipeline_backend_repo='git.example.test/local'
WHERE organization_id=10 AND slug=$1`, project, priorSourceID)
			require.NoError(t, err)
			require.EqualValues(t, 1, tag.RowsAffected())
			projectRevision := func(project string) time.Time {
				t.Helper()
				var updated time.Time
				require.NoError(t, db.QueryRow(ctx, "SELECT updated_at FROM projects WHERE organization_id=10 AND slug=$1", project).Scan(&updated))
				return updated
			}
			replacement := func(branch string, updated time.Time) string {
				return strings.TrimSuffix(payload(branch), "}") + fmt.Sprintf(`,"expected_project_updated_at":%q}`, updated.Format(time.RFC3339Nano))
			}
			invoke := func(call mcpFixtureCall, token, project, body string) string {
				return call(token, "adopt_project_pipeline_backend", mcpODCSArguments(t, project, "", "", body, nil), http.StatusOK)
			}
			advanceProject := func() error {
				_, err := db.Exec(ctx, "UPDATE projects SET updated_at=updated_at+interval '1 second' WHERE organization_id=10 AND slug=$1", project)
				return err
			}
			var oldPipeline int64
			require.NoError(t, db.QueryRow(ctx, `INSERT INTO pipeline_specs (project_id,slug,name,spec_jsonb,source_path,source_ref,last_applied_commit)
SELECT id,'old-only','Previous backend pipeline','{}','pipelines/old-only.json','refs/heads/main',$2
FROM projects WHERE organization_id=10 AND slug=$1 RETURNING id`, project, commit).Scan(&oldPipeline))
			pipelineRetained := func() bool {
				t.Helper()
				var retained bool
				require.NoError(t, db.QueryRow(ctx, "SELECT deleted_at IS NULL FROM pipeline_specs WHERE id=$1", oldPipeline).Scan(&retained))
				return retained
			}
			const permission = `SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
WHERE (r.organization_id,r.slug)=(10,'github-schema-fixture') AND (p.resource,p.action)=('pipelines','update')`
			grantPipelineUpdate := func() {
				t.Helper()
				_, err := db.Exec(ctx, "INSERT INTO role_permissions(role_id,permission_id) "+permission)
				require.NoError(t, err)
			}
			revokePipelineUpdate := func() {
				t.Helper()
				_, err := db.Exec(ctx, "DELETE FROM role_permissions WHERE (role_id,permission_id) IN ("+permission+")")
				require.NoError(t, err)
			}
			t.Cleanup(revokePipelineUpdate)
			expected := projectRevision(project)
			branch := project + "-replacement"
			requireMCPErrorCode(t, invoke(modern, user, project, payload(branch)), "AUTH_FORBIDDEN")
			requireMCPErrorCode(t, invoke(modern, user, project, replacement(branch, expected)), "AUTH_FORBIDDEN")
			request(t, http.MethodPut, projectRoute+"/pipeline-backend", user, replacement(branch, expected), http.StatusForbidden)
			require.True(t, pipelineRetained())
			grantPipelineUpdate()
			requireMCPErrorCode(t, invoke(modern, user, project, replacement(branch, expected.Add(-time.Second))), "PROJECT_PIPELINE_BACKEND_PROJECT_CHANGED")
			require.Equal(t, 5, mints, "stale or absent preconditions must stop before provider access")
			changeProjectDuringSnapshot = advanceProject
			requireMCPErrorCode(t, invoke(modern, user, project, replacement(branch, expected)), "AUTH_FORBIDDEN")

			var previousSource, previousBranch string
			require.NoError(t, db.QueryRow(ctx, `SELECT ds.slug,p.pipeline_backend_tracked_branch
FROM projects p JOIN data_sources ds ON (ds.organization_id,ds.id)=(p.organization_id,p.pipeline_backend_data_source_id)
WHERE p.organization_id=10 AND p.slug=$1`, project).Scan(&previousSource, &previousBranch))
			require.Equal(t, priorSource, previousSource)
			require.Equal(t, project, previousBranch)

			workerRequest := uuid.New()
			require.NoError(t, executions.Create(ctx, db, executionrequests.Request{
				ID: workerRequest, OrganizationSlug: "first", Kind: "delegated_odcs_source_snapshot",
				RequestCiphertext: []byte("synthetic"), DeadlineAt: deadline,
			}, deadline))
			t.Cleanup(func() {
				_, err := db.Exec(context.WithoutCancel(ctx), "DELETE FROM execution_requests WHERE id=$1", workerRequest)
				require.NoError(t, err)
			})
			require.NotNil(t, rejectedRequest.Delegated.ExpectedProjectUpdatedAt)
			require.True(t, rejectedRequest.Delegated.ExpectedProjectUpdatedAt.Equal(expected))
			target.RequestID, target.Branch = workerRequest, branch
			target.ExpectedProjectUpdatedAt = expected
			bound, err := executions.BindDelegatedProjectGitSource(ctx, db, target)
			require.NoError(t, err)
			require.False(t, bound, "the restricted execution row cannot capture a stale project")
			target.ExpectedProjectUpdatedAt = projectRevision(project)
			bound, err = executions.BindDelegatedProjectGitSource(ctx, db, target)
			require.NoError(t, err)
			require.True(t, bound)
			workerClaim, claimed, err := executions.Claim(ctx, executorPool, workerRequest)
			require.NoError(t, err)
			require.True(t, claimed)
			checkReplacement := func() executionrequests.ProjectGitSourceAuthorization {
				t.Helper()
				operation := datasourcessvc.AdoptPipelineBackendOperation
				facts, err := executions.ClaimedProjectGitSourceAuthorization(ctx, executorPool, workerRequest, workerClaim.ClaimToken,
					authorization.DelegationScopeKey(authorization.SourceDelegatedUser, operation),
					authorization.DelegationScopeKey(authorization.SourceDelegatedMachine, operation),
					target.PipelineDir, "projects:update")
				require.NoError(t, err)
				return facts
			}
			pipelineAllowed := func(facts model.AuthorizationFacts) bool {
				t.Helper()
				allowed, err := authorization.CanWithResolvedFacts(ctx, model.Update, model.ResourcePipelines, facts)
				require.NoError(t, err)
				return allowed
			}
			facts := checkReplacement()
			require.True(t, facts.Replacement)
			require.Equal(t, target.ProjectTarget, facts.Project.TargetID)
			require.True(t, pipelineAllowed(facts.Project))
			revokePipelineUpdate()
			facts = checkReplacement()
			require.Equal(t, target.ProjectTarget, facts.Project.TargetID)
			require.False(t, pipelineAllowed(facts.Project))
			grantPipelineUpdate()
			require.NoError(t, advanceProject())
			require.Empty(t, checkReplacement().Project.TargetID, "a project change invalidates the previously claimed authority")

			require.True(t, pipelineRetained())
			require.Contains(t, mcpStructuredResult(t, invoke(modern, user, project, replacement(branch, projectRevision(project)))), branch)
			require.False(t, pipelineRetained(), "the authorized reconciliation removes the old-only pipeline")
			require.Contains(t, request(t, http.MethodPut, projectRoute+"/pipeline-backend", user, replacement(branch, expected), http.StatusConflict),
				"PROJECT_PIPELINE_BACKEND_PROJECT_CHANGED")
			restProject, legacyProject := projectSlugs[0], projectSlugs[2]
			require.Contains(t, request(t, http.MethodPut, "/organizations/first/projects/"+restProject+"/pipeline-backend", user,
				replacement(restProject+"-replacement", projectRevision(restProject)), http.StatusOK), restProject+"-replacement")
			require.Contains(t, mcpStructuredResult(t, invoke(compatibility, machine, legacyProject,
				replacement(legacyProject+"-replacement", projectRevision(legacyProject)))), legacyProject+"-replacement")
		})
	})
}
