package e2e

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/cgi" //nolint:gosec // Synthetic Git HTTP backend on the pinned Go toolchain.
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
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
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/pipelinewebhooksvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	"github.com/Braidplane/braidplane-core/service/worker/producer"
)

func checkDelegatedGitProvider(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack,
	schemaJobs producer.DataSourceSchemaImportProducer, queries queriessvc.Service, queryExecutor, queuedExecutor *queriessvc.ConnectorExecutor,
	pipelines pipelinesvc.Service, webhooks *pipelinewebhooksvc.Service, webhookCipher crypto.CredentialCipher,
	request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	const path = "/organizations/first/data-sources/git-https-provider"
	const providerToken = "synthetic-git-https-token"
	const fixtureRow = "qualified-git-row"
	ctx := t.Context()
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
	runGit("config", "user.name", "Fixture")
	runGit("config", "user.email", "fixture@example.test")
	require.NoError(t, os.WriteFile(filepath.Join(repo, "data.csv"), []byte("qualified_id\n"+fixtureRow+"\n"), 0o600))
	runGit("add", "data.csv")
	runGit("commit", "--no-gpg-sign", "-m", "seed fixture")

	credential, err := stack.Credentials.CreateStaticSecret(ctx, credentialssvc.CreateStaticSecretParams{
		Owner:          credentialssvc.CredentialOwner{OrgSlug: "first", DataSourceSlug: "git-https-provider"},
		CredentialType: credentialssvc.StaticCredentialTypeGit,
		PlaintextJSON:  []byte(`{"auth_type":"https","username":"fixture","token":"` + providerToken + `"}`),
	})
	require.NoError(t, err)
	_, err = db.Exec(ctx, `INSERT INTO data_sources (organization_id,credential_id,name,slug,type,is_active,config)
		SELECT 10,id,'Qualified Git HTTPS source','git-https-provider','git',true,
			'{"repo_url":"https://git.example.test/fixture.git","default_branch":"main","allow_private_hosts":true}'
		FROM credentials WHERE organization_id=10 AND slug=$1`, credential.Slug)
	require.NoError(t, err)
	for name, payload := range map[string]string{
		"read":  `{"type":"git","operation":"read","path":"data.csv","format":"csv"}`,
		"write": `{"type":"git","operation":"write","path":"data.csv","content":[{"id":"sample"}]}`,
	} {
		data, err := json.Marshal(map[string]string{"statement": payload})
		require.NoError(t, err)
		_, err = queries.Create(ctx, "first", "git-https-provider", model.SystemEventActor(), &queriessvc.CreateParams{Name: name, Data: data})
		require.NoError(t, err)
	}
	_, err = db.Exec(ctx, `
		INSERT INTO roles (organization_id,name,slug) VALUES (10,'Git HTTPS provider fixture','git-https-provider-fixture');
		INSERT INTO permissions (resource,action) VALUES ('datasources','update'),('queries','execute') ON CONFLICT DO NOTHING;
		INSERT INTO role_permissions (role_id,permission_id) SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
			WHERE r.organization_id=10 AND r.slug='git-https-provider-fixture' AND (p.resource,p.action) IN (('datasources','update'),('queries','execute'));
		INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
			SELECT 10,actor.member_id,actor.api_key_id,r.id,'resource','datasources',ds.id FROM data_sources ds
			JOIN roles r ON r.organization_id=ds.organization_id AND r.slug='git-https-provider-fixture'
			CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
			WHERE ds.organization_id=10 AND ds.slug='git-https-provider';
		INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
			SELECT 10,actor.member_id,actor.api_key_id,r.id,'resource','queries',q.id FROM queries q JOIN data_sources ds ON q.data_source_id=ds.id
			JOIN roles r ON r.organization_id=ds.organization_id AND r.slug='git-https-provider-fixture'
			CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
			WHERE ds.organization_id=10 AND ds.slug='git-https-provider'`)
	require.NoError(t, err)
	request(t, http.MethodPost, path+"/queries/write/execute", issueToken(t, false), "{}", http.StatusForbidden)

	logger := slog.New(slog.DiscardHandler)
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	dispatch := make(proposalDispatchFixture, 1)
	broker, err := executionbroker.New(stack.Txm, cipher, dispatch, 10*time.Second, nil, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, broker.Close()) })
	isolated, err := executionbroker.New(postgres.NewTransactionManager(proposalExecutorPool(t, db)), cipher, dispatch,
		10*time.Second, connector.NewConnectorWithTransportPolicy(connector.NewConnector, true), logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	*queryExecutor = broker
	t.Cleanup(func() {
		*queryExecutor = nil
		require.NoError(t, isolated.Close())
	})
	service, err := datasourcessvc.New(stack.Txm, stack.Repo, stack.SchemaRepo, nil, stack.Credentials,
		datasourcessvc.NewNoopGitHubAppManager(), datasourcessvc.NewNoopGitLabWebhookManager(), stack.Admission,
		nil, eventtest.NewProducer(nil), schemaJobs, datasourcessvc.ServiceConfig{SchemaIntrospectionExecutor: broker})
	require.NoError(t, err)
	worker := consumer.NewDataSourceSchemaImportWorker(service, logger)
	queuedRead := newQueuedPlainGitReads(t, db, pipelines, webhooks, webhookCipher, 9752, "git-https-provider")
	previousQueuedExecutor := *queuedExecutor
	*queuedExecutor = broker
	t.Cleanup(func() { *queuedExecutor = previousQueuedExecutor })

	for _, tc := range []struct {
		name               string
		schema, machine    bool
		change             string
		mode, runStatus    string
		discovery, uploads int32
		status             int
	}{
		{name: "schema-refresh", schema: true, machine: true, discovery: 1},
		{name: "schema-changed-config", schema: true, change: "config"},
		{name: "schema-revoked-after-discovery", schema: true, change: "revoke", discovery: 1},
		{name: "schema-incomplete-provider-response", schema: true, change: "partial", discovery: 1, uploads: 1},
		{name: "saved-read", discovery: 1, status: http.StatusOK},
		{name: "saved-read-changed-credential", change: "credential", status: http.StatusForbidden},
		{name: "saved-read-revoked-after-discovery", machine: true, change: "revoke", discovery: 1, status: http.StatusForbidden},
		{name: "saved-read-incomplete-provider-response", change: "partial", discovery: 1, uploads: 1, status: http.StatusUnprocessableEntity},
		{name: "saved-read-changed-statement", change: "statement", status: http.StatusForbidden},

		{name: "manual-read", mode: "manual", runStatus: "succeeded", discovery: 1},
		{name: "manual-configuration-changed", mode: "manual", runStatus: "canceled", change: "config"},
		{name: "manual-revoked-before-fetch", mode: "manual", runStatus: "canceled", change: "revoke", discovery: 1},
		{name: "manual-truncated-pack", mode: "manual", runStatus: "failed", change: "partial", discovery: 1, uploads: 1},
		{name: "replay-read", mode: "replay", runStatus: "succeeded", machine: true, discovery: 1},
		{name: "replay-credential-changed", mode: "replay", runStatus: "canceled", machine: true, change: "credential"},
		{name: "replay-revoked-before-fetch", mode: "replay", runStatus: "canceled", machine: true, change: "revoke", discovery: 1},
		{name: "replay-truncated-pack", mode: "replay", runStatus: "failed", machine: true, change: "partial", discovery: 1, uploads: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			token := issueToken(t, tc.machine)
			backend := &cgi.Handler{
				Path: gitPath, Args: []string{"http-backend"},
				Env: []string{"GIT_PROJECT_ROOT=" + root, "GIT_HTTP_EXPORT_ALL=1", "REMOTE_USER=fixture"},
			}
			var discovery, uploads atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				user, password, ok := r.BasicAuth()
				assert.True(t, ok)
				assert.Equal(t, "fixture", user)
				assert.Equal(t, providerToken, password)
				switch {
				case r.Method == http.MethodGet && r.URL.RequestURI() == "/fixture.git/info/refs?service=git-upload-pack":
					discovery.Add(1)
					if tc.change == "revoke" {
						_, err := db.Exec(ctx, "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(token))
						assert.NoError(t, err)
					}
				case r.Method == http.MethodPost && r.URL.RequestURI() == "/fixture.git/git-upload-pack":
					uploads.Add(1)
					if tc.change == "partial" {
						w.Header().Set("Content-Type", "application/x-git-upload-pack-result")
						w.Header().Set("Content-Length", "64")
						_, _ = w.Write([]byte("0008NAK\n"))
						return
					}
				default:
					t.Errorf("unexpected Git request %s %s", r.Method, r.URL.RequestURI())
					w.WriteHeader(http.StatusNotFound)
					return
				}
				backend.ServeHTTP(w, r)
			}))
			t.Cleanup(server.Close)
			transport := http.DefaultTransport
			http.DefaultTransport = server.Client().Transport
			t.Cleanup(func() { http.DefaultTransport = transport })

			repoURL := "HTTPS://" + strings.TrimPrefix(server.URL, "https://") + "/fixture.git"
			_, err := db.Exec(ctx, `UPDATE data_sources SET config=jsonb_build_object('repo_url',$1::text,'default_branch',' main ','allow_private_hosts',true),
				connection_test_revision=connection_test_revision+1 WHERE organization_id=10 AND slug='git-https-provider'`, repoURL)
			require.NoError(t, err)
			processed := make(chan error, 1)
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
					case tc.mode != "":
						assert.Equal(t, "delegated_pipeline_connector", kind)
						bound, err := queuedRead.checkHandoff(ctx, id.String(), tc.mode, tc.name)
						if err != nil {
							processed <- err
							return
						}
						assert.True(t, bound, "executor must bind the saved source and exact queued attempt")
					case tc.schema:
						assert.Equal(t, "delegated_git_schema_introspection", kind)
					default:
						assert.Equal(t, "delegated_git_saved_query", kind)
					}
					var err error
					switch tc.change {
					case "credential":
						_, err = db.Exec(ctx, "UPDATE credentials SET updated_at=clock_timestamp() WHERE organization_id=10 AND slug=$1", credential.Slug)
					case "config":
						_, err = db.Exec(ctx, `UPDATE data_sources SET config=jsonb_set(config,'{default_branch}','"other"')
							WHERE organization_id=10 AND slug='git-https-provider'`)
					case "statement":
						_, err = db.Exec(ctx, `UPDATE queries q SET data=jsonb_build_object('statement',$1::text) FROM data_sources ds
							WHERE q.data_source_id=ds.id AND ds.organization_id=10 AND ds.slug='git-https-provider' AND q.slug='read'`,
							`{"type":"git","operation":"read","path":"other.csv","format":"csv"}`)
					}
					if err != nil {
						processed <- err
						return
					}
					_, err = isolated.Process(ctx, id)
					processed <- err
				case <-ctx.Done():
					processed <- ctx.Err()
				}
			}()
			switch {
			case tc.mode != "":
				queuedRead.run(t, tc.mode, tc.name, token, tc.runStatus, fixtureRow, providerToken, request)
			case tc.schema:
				cache := func() (string, string) {
					t.Helper()
					var schema, status string
					require.NoError(t, db.QueryRow(ctx, `SELECT coalesce(sm.schema_data::text,''),ds.schema_import_status
						FROM data_sources ds LEFT JOIN schema_metadata sm ON sm.data_source_id=ds.id
						WHERE ds.organization_id=10 AND ds.slug='git-https-provider'`).Scan(&schema, &status))
					return schema, status
				}
				before, _ := cache()
				request(t, http.MethodPost, path+"/schema", token, "", http.StatusAccepted)
				job := &river.Job[jobs.DataSourceSchemaImportArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
				require.NoError(t, db.QueryRow(ctx, `SELECT j.id,j.args,j.queue FROM river_job j JOIN data_sources d ON j.args->>'attempt_id'=d.schema_import_attempt_id
					WHERE j.kind='data_source_schema_import' AND d.organization_id=10 AND d.slug='git-https-provider'`).Scan(&job.ID, &job.EncodedArgs, &job.Queue))
				require.Equal(t, jobs.DelegatedDataSourceSchemaImportQueue, job.Queue)
				require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
				require.True(t, job.Args.Delegated && job.Args.Provider != nil && job.Args.Provider.Git)
				require.NotContains(t, string(job.EncodedArgs), providerToken)
				err := worker.Work(ctx, job)
				after, status := cache()
				switch tc.change {
				case "":
					require.NoError(t, err)
					require.Equal(t, "ready", status)
					require.Contains(t, after, "qualified_id")
				case "partial":
					require.NoError(t, err)
					require.Equal(t, "failed", status)
					require.Equal(t, before, after)
				default:
					require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
					require.Equal(t, "failed", status)
					require.Equal(t, before, after)
				}
			default:
				history := func() int {
					t.Helper()
					var count int
					require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM query_executions e JOIN queries q ON q.id=e.query_id
						JOIN data_sources ds ON ds.id=q.data_source_id WHERE ds.organization_id=10 AND ds.slug='git-https-provider'`).Scan(&count))
					return count
				}
				before := history()
				body := request(t, http.MethodPost, path+"/queries/read/execute", token, "{}", tc.status)
				if tc.status == http.StatusOK {
					require.Contains(t, body, fixtureRow)
					require.Equal(t, before+1, history())
				} else {
					require.NotContains(t, body, fixtureRow)
					require.Equal(t, before, history())
				}
				require.NotContains(t, body, providerToken)
			}
			require.NoError(t, <-processed)
			require.Equal(t, tc.discovery, discovery.Load())
			if tc.change == "" {
				require.Positive(t, uploads.Load())
			} else {
				require.Equal(t, tc.uploads, uploads.Load())
			}
		})
	}
	t.Run("queued HTTPS writes", func(t *testing.T) {
		runGit("config", "receive.denyCurrentBranch", "updateInstead")
		checkQueuedPlainGitSink(t, db, stack.Credentials, pipelines, webhooks, webhookCipher, dispatch, isolated, root, repo, gitPath,
			providerToken, fixtureRow, nil, nil, request, issueToken)
	})
	t.Run("queued HTTPS retained file writes", func(t *testing.T) {
		if runtime.GOOS != "linux" {
			t.Skip("retained Git files require Linux process limits")
		}
		payload := seedQueuedGitRetainedPayload(t, repo)
		runGit("config", "receive.denyCurrentBranch", "updateInstead")
		checkQueuedPlainGitSink(t, db, stack.Credentials, pipelines, webhooks, webhookCipher, dispatch, isolated, root, repo, gitPath,
			providerToken, fixtureRow, payload, nil, request, issueToken)
	})
}
