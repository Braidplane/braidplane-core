package e2e

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"runtime"
	"strings"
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
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/testutil/gitsshfixture"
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

func checkDelegatedGitSSHProvider(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack,
	schemaJobs producer.DataSourceSchemaImportProducer, queries queriessvc.Service, queryExecutor, queuedExecutor *queriessvc.ConnectorExecutor,
	pipelines pipelinesvc.Service, webhooks *pipelinewebhooksvc.Service, webhookCipher crypto.CredentialCipher,
	request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	ctx := t.Context()
	const source = "git-ssh-provider"
	const path = "/organizations/first/data-sources/" + source
	const savedRead = `{"type":"git","operation":"read","path":"data.csv","format":"csv"}`
	const marker = "ssh-fixture-row"
	fixture := gitsshfixture.Start(t)
	config, err := json.Marshal(map[string]any{"repo_url": fixture.URL, "default_branch": "main", "allow_private_hosts": true})
	require.NoError(t, err)
	payload, err := json.Marshal(map[string]string{
		"auth_type": "ssh", "ssh_private_key": fixture.EncryptedKey, "ssh_passphrase": gitsshfixture.Passphrase,
		"ssh_known_hosts": fixture.KnownHosts,
	})
	require.NoError(t, err)
	credential, err := stack.Credentials.CreateStaticSecret(ctx, credentialssvc.CreateStaticSecretParams{
		Owner:          credentialssvc.CredentialOwner{OrgSlug: "first", DataSourceSlug: source},
		CredentialType: credentialssvc.StaticCredentialTypeGit, PlaintextJSON: payload,
	})
	require.NoError(t, err)
	_, err = db.Exec(ctx, `INSERT INTO data_sources (organization_id,credential_id,name,slug,type,is_active,config)
SELECT 10,id,'Qualified Git SSH source',$1,'git',true,$2::jsonb FROM credentials WHERE organization_id=10 AND slug=$3`, source, config, credential.Slug)
	require.NoError(t, err)
	for name, statement := range map[string]string{
		"read":  savedRead,
		"write": `{"type":"git","operation":"write","path":"data.csv","content":[{"id":"sample"}]}`,
	} {
		data, err := json.Marshal(map[string]string{"statement": statement})
		require.NoError(t, err)
		_, err = queries.Create(ctx, "first", source, model.SystemEventActor(), &queriessvc.CreateParams{Name: name, Data: data})
		require.NoError(t, err)
	}
	_, err = db.Exec(ctx, `
INSERT INTO roles (organization_id,name,slug) VALUES (10,'Git SSH provider fixture','git-ssh-provider-fixture');
INSERT INTO permissions (resource,action) VALUES ('datasources','update'),('queries','execute') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
    WHERE r.organization_id=10 AND r.slug='git-ssh-provider-fixture' AND (p.resource,p.action) IN (('datasources','update'),('queries','execute'));
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
    SELECT 10, actor.member_id, actor.api_key_id, r.id, 'resource','datasources',ds.id FROM data_sources ds
    JOIN roles r ON r.organization_id=ds.organization_id AND r.slug='git-ssh-provider-fixture'
    CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
    WHERE ds.organization_id=10 AND ds.slug='git-ssh-provider';
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
    SELECT 10, actor.member_id, actor.api_key_id, r.id, 'resource','queries',q.id FROM queries q JOIN data_sources ds ON q.data_source_id=ds.id
    JOIN roles r ON r.organization_id=ds.organization_id AND r.slug='git-ssh-provider-fixture'
    CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
    WHERE ds.organization_id=10 AND ds.slug='git-ssh-provider';`)
	require.NoError(t, err)
	logger := slog.New(slog.DiscardHandler)
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	dispatch := make(proposalDispatchFixture, 1)
	broker, err := executionbroker.New(stack.Txm, cipher, dispatch, 10*time.Second, nil, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, broker.Close()) })
	executor, err := executionbroker.New(postgres.NewTransactionManager(proposalExecutorPool(t, db)), cipher, dispatch,
		10*time.Second, connector.NewConnector, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, executor.Close()) })
	pool, err := connector.NewManager(connector.NewConnector, connector.RuntimePoolSettings{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pool.Close()) })
	direct, err := queriessvc.NewLocalConnectorExecutor(pool)
	require.NoError(t, err)
	t.Cleanup(func() { *queryExecutor = nil })
	service, err := datasourcessvc.New(stack.Txm, stack.Repo, stack.SchemaRepo, nil, stack.Credentials,
		datasourcessvc.NewNoopGitHubAppManager(), datasourcessvc.NewNoopGitLabWebhookManager(), stack.Admission,
		nil, eventtest.NewProducer(nil), schemaJobs, datasourcessvc.ServiceConfig{SchemaIntrospectionExecutor: broker})
	require.NoError(t, err)
	worker := consumer.NewDataSourceSchemaImportWorker(service, logger)
	queuedRead := newQueuedPlainGitReads(t, db, pipelines, webhooks, webhookCipher, 9753, source)
	previousQueuedExecutor := *queuedExecutor
	*queuedExecutor = broker
	t.Cleanup(func() { *queuedExecutor = previousQueuedExecutor })

	for _, tc := range []struct {
		name, change, query            string
		mode, runStatus                string
		schema, machine, direct        bool
		wantConnection, wantUploadPack bool
		status                         int
	}{
		{name: "schema-refresh", schema: true, machine: true, wantConnection: true, wantUploadPack: true},
		{name: "schema-changed-config", schema: true, change: "config"},
		{name: "schema-revoked-during-authentication", schema: true, change: "auth", wantConnection: true},
		{name: "schema-truncated-pack", schema: true, change: "partial", wantConnection: true, wantUploadPack: true},
		{name: "saved-read", status: http.StatusOK, wantConnection: true, wantUploadPack: true},
		{name: "saved-read-machine", machine: true, status: http.StatusOK, wantConnection: true, wantUploadPack: true},
		{name: "saved-read-direct", direct: true, status: http.StatusOK, wantConnection: true, wantUploadPack: true},
		{name: "saved-write-denied", query: "write", status: http.StatusForbidden},
		{name: "saved-read-changed-credential", change: "credential", status: http.StatusForbidden},
		{name: "saved-read-changed-statement", change: "statement", status: http.StatusForbidden},
		{name: "saved-read-revoked-during-pack", change: "pack", status: http.StatusForbidden, wantConnection: true, wantUploadPack: true},
		{name: "saved-read-revoked-during-pack-direct", change: "pack", direct: true, status: http.StatusForbidden, wantConnection: true, wantUploadPack: true},
		{name: "saved-read-truncated-pack", change: "partial", status: http.StatusUnprocessableEntity, wantConnection: true, wantUploadPack: true},

		{name: "manual-read", mode: "manual", runStatus: "succeeded", wantConnection: true, wantUploadPack: true},
		{name: "manual-configuration-changed", mode: "manual", runStatus: "canceled", change: "config"},
		{name: "manual-revoked-before-upload-pack", mode: "manual", runStatus: "canceled", change: "auth", wantConnection: true},
		{name: "manual-truncated-pack", mode: "manual", runStatus: "failed", change: "partial", wantConnection: true, wantUploadPack: true},
		{name: "replay-read", mode: "replay", runStatus: "succeeded", machine: true, wantConnection: true, wantUploadPack: true},
		{name: "replay-credential-changed", mode: "replay", runStatus: "canceled", machine: true, change: "credential"},
		{name: "replay-revoked-during-pack", mode: "replay", runStatus: "canceled", machine: true, change: "pack", wantConnection: true, wantUploadPack: true},
		{name: "replay-truncated-pack", mode: "replay", runStatus: "failed", machine: true, change: "partial", wantConnection: true, wantUploadPack: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			*queryExecutor = broker
			if tc.direct {
				*queryExecutor = direct
			}
			_, err := db.Exec(ctx, `UPDATE data_sources SET config=$1::jsonb WHERE organization_id=10 AND slug=$2`, config, source)
			require.NoError(t, err)
			token := issueToken(t, tc.machine)
			revoke := func() {
				_, err := db.Exec(ctx, "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(token))
				assert.NoError(t, err)
			}
			fixture.Hooks.Store(&gitsshfixture.Hooks{
				OnAuthentication: func() {
					if tc.change == "auth" {
						revoke()
					}
				},
				OnPack: func() {
					if tc.change == "pack" {
						revoke()
					}
				},
				TruncatePack: tc.change == "partial",
			})
			connections, uploads := fixture.Handshakes.Load(), fixture.UploadPacks.Load()
			processed := make(chan error, 1)
			handoff := !tc.direct && tc.query == ""
			if handoff {
				go func() {
					select {
					case id := <-dispatch:
						if err := waitForFixtureExecution(ctx, db, id.String()); err != nil {
							processed <- err
							return
						}
						var kind string
						err := db.QueryRow(ctx, "SELECT kind FROM execution_requests WHERE id=$1", id.String()).Scan(&kind)
						if err == nil {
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
								assert.Equal(t, "delegated_git_ssh_schema_introspection", kind)
							default:
								assert.Equal(t, "delegated_git_ssh_saved_query", kind)
							}
							switch tc.change {
							case "config":
								_, err = db.Exec(ctx, `UPDATE data_sources SET config=config || jsonb_build_object('repo_url',$1::text) WHERE organization_id=10 AND slug=$2`,
									strings.Replace(fixture.URL, "/fixture.git", "/other.git", 1), source)
							case "credential":
								_, err = db.Exec(ctx, `UPDATE credentials SET updated_at=updated_at+interval '1 second' WHERE organization_id=10 AND slug=$1`, credential.Slug)
							case "statement":
								_, err = db.Exec(ctx, `UPDATE queries SET data=jsonb_set(data,'{statement}',to_jsonb(replace(data->>'statement','data.csv','other.csv'))),
updated_at=updated_at+interval '1 second' WHERE slug='read' AND data_source_id=(SELECT id FROM data_sources WHERE slug=$1 AND organization_id=10)`, source)
							}
						}
						if err == nil {
							_, err = executor.Process(ctx, id)
						}
						processed <- err
					case <-ctx.Done():
						processed <- ctx.Err()
					}
				}()
			}
			switch {
			case tc.mode != "":
				queuedRead.run(t, tc.mode, tc.name, token, tc.runStatus, marker, gitsshfixture.Passphrase, request)
			case tc.schema:
				cache := func() (string, string) {
					t.Helper()
					var data, status string
					require.NoError(t, db.QueryRow(ctx, `SELECT coalesce(sm.schema_data::text,''), ds.schema_import_status
FROM data_sources ds LEFT JOIN schema_metadata sm ON sm.data_source_id=ds.id WHERE ds.organization_id=10 AND ds.slug=$1`, source).Scan(&data, &status))
					return data, status
				}
				before, _ := cache()
				request(t, http.MethodPost, path+"/schema", token, "", http.StatusAccepted)
				job := &river.Job[jobs.DataSourceSchemaImportArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
				require.NoError(t, db.QueryRow(ctx, `SELECT j.id,j.args,j.queue FROM river_job j JOIN data_sources d ON j.args->>'attempt_id'=d.schema_import_attempt_id
WHERE j.kind='data_source_schema_import' AND d.organization_id=10 AND d.slug=$1`, source).Scan(&job.ID, &job.EncodedArgs, &job.Queue))
				require.Equal(t, jobs.DelegatedDataSourceSchemaImportQueue, job.Queue)
				require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
				require.True(t, job.Args.Delegated && job.Args.Provider != nil && job.Args.Provider.GitSSH)
				require.NotContains(t, string(job.EncodedArgs), gitsshfixture.Passphrase)
				require.NotContains(t, string(job.EncodedArgs), "PRIVATE KEY")
				workErr := worker.Work(ctx, job)
				after, status := cache()
				switch tc.change {
				case "":
					require.NoError(t, workErr)
					require.Equal(t, "ready", status)
					require.Contains(t, after, "name")
				case "partial":
					require.NoError(t, workErr)
					require.Equal(t, "failed", status)
					require.Equal(t, before, after)
				default:
					require.ErrorIs(t, workErr, authorization.ErrQueuedAuthorityLost)
					require.Equal(t, "failed", status)
					require.Equal(t, before, after)
				}
			default:
				query := tc.query
				if query == "" {
					query = "read"
				}
				history := func() int {
					t.Helper()
					var count int
					require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM query_executions e JOIN queries q ON q.id=e.query_id
JOIN data_sources ds ON ds.id=q.data_source_id WHERE ds.organization_id=10 AND ds.slug=$1`, source).Scan(&count))
					return count
				}
				before := history()
				body := request(t, http.MethodPost, path+"/queries/"+query+"/execute", token, "{}", tc.status)
				if tc.change == "statement" {
					_, err = db.Exec(ctx, `UPDATE queries SET data=jsonb_set(data,'{statement}',to_jsonb($1::text))
WHERE slug='read' AND data_source_id=(SELECT id FROM data_sources WHERE slug=$2 AND organization_id=10)`, savedRead, source)
					require.NoError(t, err)
				}
				if tc.status == http.StatusOK {
					require.Contains(t, body, marker)
					require.Equal(t, before+1, history())
				} else {
					require.NotContains(t, body, marker)
					require.Equal(t, before, history())
				}
				require.NotContains(t, body, gitsshfixture.Passphrase)
				require.NotContains(t, body, "PRIVATE KEY")
			}
			if handoff {
				require.NoError(t, <-processed)
			} else {
				require.Empty(t, dispatch)
			}
			require.Equal(t, tc.wantConnection, fixture.Handshakes.Load() > connections)
			require.Equal(t, tc.wantUploadPack, fixture.UploadPacks.Load() > uploads)
		})
	}
	t.Run("queued SSH writes", func(t *testing.T) {
		provider := gitsshfixture.StartWritable(t)
		checkQueuedPlainGitSink(t, db, stack.Credentials, pipelines, webhooks, webhookCipher, dispatch, executor,
			"", provider.Repository, "git", gitsshfixture.Passphrase, marker, nil, provider, request, issueToken)
	})
	t.Run("queued SSH retained file writes", func(t *testing.T) {
		if runtime.GOOS != "linux" {
			t.Skip("retained Git files require Linux process limits")
		}
		provider := gitsshfixture.StartWritable(t)
		payload := seedQueuedGitRetainedPayload(t, provider.Repository)
		checkQueuedPlainGitSink(t, db, stack.Credentials, pipelines, webhooks, webhookCipher, dispatch, executor,
			"", provider.Repository, "git", gitsshfixture.Passphrase, marker, payload, provider, request, issueToken)
	})
}
