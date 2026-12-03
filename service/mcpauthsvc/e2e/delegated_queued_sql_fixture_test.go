package e2e

import (
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/pipelinewebhooksvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

type queuedSQLSource struct {
	kind                   model.DataSourceType
	pipelineID             int
	slug, password, marker string
	openProxy              func(*testing.T, context.Context, string, func() error) *queuedSQLProxy
}

func checkQueuedSQLReads(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, executorDB *pgxpool.Pool, source queuedSQLSource,
	queuedExecutor *queriessvc.ConnectorExecutor, pipelines pipelinesvc.Service, webhooks *pipelinewebhooksvc.Service, webhookCipher crypto.CredentialCipher,
	request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	pipelineID := source.pipelineID
	kind := source.kind.String()
	path := "/organizations/first/projects/visible/environments/queued-" + kind + "-qa/pipelines/queued-" + kind + "-read:execute"
	suffix := ` AS fixture_position, '` + source.marker + `' AS fixture_marker UNION ALL SELECT 2, 'synthetic-queued-sql-second-row' ORDER BY fixture_position`
	manual := `{"type":"` + kind + `","sql":"SELECT 1` + suffix + `"}`
	replayStatement := `{"type":"` + kind + `","sql":"SELECT {{count}}` + suffix + `"}`
	seedQueuedReadPipeline(t, db, int64(pipelineID), source.kind, kind, source.slug, "sql", manual)
	replay := newQueuedReadReplayFixture(t, db, webhooks, webhookCipher, int64(pipelineID), kind, "sql", replayStatement)
	var savedConfig []byte
	require.NoError(t, db.QueryRow(t.Context(), `UPDATE data_sources SET read_only=true WHERE organization_id=10 AND slug=$1
        RETURNING config`, source.slug).Scan(&savedConfig))

	logger := slog.New(slog.DiscardHandler)
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	dispatch := make(proposalDispatchFixture, 1)
	broker, err := executionbroker.New(stack.Txm, cipher, dispatch, 10*time.Second, nil, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	*queuedExecutor = broker
	t.Cleanup(func() {
		*queuedExecutor = nil
		require.NoError(t, broker.Close())
	})
	worker := consumer.NewPipelineRunExecutionWorker(pipelines, logger)
	for _, entry := range []struct {
		name   string
		replay bool
		query  int
	}{{"manual", false, pipelineID}, {"replay", true, pipelineID + 100}} {
		for _, tc := range []struct {
			name, change                  string
			machine                       bool
			connections, statements, rows int32
		}{
			{name: "allowed-user", connections: 1, statements: 1, rows: 1},
			{name: "allowed-machine", machine: true, connections: 1, statements: 1, rows: 1},
			{name: "changed-config-after-handoff", change: "config"},
			{name: "rotated-credential-after-handoff", change: "credential"},
			{name: "revoked-before-connect", change: "connect"},
			{name: "revoked-after-read-only-begin", change: "begin", connections: 1},
			{name: "revoked-after-prepare", change: "prepare", connections: 1},
			{name: "revoked-during-result", change: "result", connections: 1, statements: 1, rows: 1},
			{name: "truncated-result", change: "truncated", connections: 1, statements: 1, rows: 1},
		} {
			usesPrepare := entry.replay || source.kind == model.DataSourceTypePostgres
			if tc.change == "prepare" && !usesPrepare {
				continue
			}
			t.Run(entry.name+"-"+tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()
				token := issueToken(t, tc.machine)
				revoke := func() error {
					_, err := db.Exec(ctx, "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(token))
					return err
				}
				proxy := source.openProxy(t, ctx, tc.change, revoke)
				_, err := db.Exec(ctx, `UPDATE data_sources SET config=jsonb_set(jsonb_set($1::jsonb,'{port}',to_jsonb($2::int)),'{host}','"127.0.0.1"')
                    WHERE organization_id=10 AND slug=$3`, savedConfig, proxy.port, source.slug)
				require.NoError(t, err)
				isolated, err := executionbroker.New(postgres.NewTransactionManager(executorDB), cipher, dispatch, 10*time.Second,
					func(ctx context.Context, kind model.DataSourceType, config, credentials []byte) (connector.Connector, error) {
						if tc.change == "connect" {
							if err := revoke(); err != nil {
								return nil, err
							}
						}
						return connector.NewConnector(transportsecurity.WithPlaintext(ctx), kind, config, credentials)
					}, logger, testutil.FakeOperationAdmission{})
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, isolated.Close()) })

				var before int
				require.NoError(t, db.QueryRow(ctx, "SELECT count(*) FROM query_executions WHERE query_id=$1", entry.query).Scan(&before))
				name := entry.name + "-" + tc.name
				var replayJob *river.Job[jobs.PipelineWebhookDeliveryArgs]
				var jobID int64
				done := make(chan error, 1)
				if entry.replay {
					replayJob = replay.enqueue(t, name, token, false, request)
					jobID = replayJob.ID
					require.NotContains(t, string(replayJob.EncodedArgs), source.password)
					go func() { done <- replay.worker.Work(ctx, replayJob) }()
				} else {
					request(t, http.MethodPost, path, token, `{"run_slug":"`+name+`"}`, http.StatusAccepted)
					job := &river.Job[jobs.PipelineRunExecutionArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
					require.NoError(t, db.QueryRow(ctx, `UPDATE river_job j SET state='running' FROM pipeline_runs run
                        WHERE run.worker_job_id=j.id AND run.project_environment_id=$1 AND run.run_slug=$2 RETURNING j.id,j.args,j.queue`, pipelineID, name).
						Scan(&job.ID, &job.EncodedArgs, &job.Queue))
					jobID = job.ID
					require.Equal(t, jobs.DelegatedPipelineRunQueue, job.Queue)
					require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
					require.NotContains(t, string(job.EncodedArgs), source.password)
					go func() { done <- worker.Work(ctx, job) }()
				}

				wantStatus, wantCode, wantHistory := "succeeded", "", before+1
				var wantError error
				switch tc.change {
				case "truncated":
					wantStatus, wantCode, wantHistory = "failed", "query_failed", before
				case "config", "credential", "connect", "begin", "prepare", "result":
					wantStatus, wantCode, wantHistory = "canceled", "delegated_provider_authority_lost", before
					wantError = authorization.ErrQueuedAuthorityLost
				}
				select {
				case err := <-done:
					var timeline string
					require.NoError(t, db.QueryRow(ctx, "SELECT timeline::text FROM pipeline_runs WHERE worker_job_id=$1", jobID).Scan(&timeline))
					t.Fatalf("run finished before isolated dispatch: %v\n%s", err, timeline)
				case <-ctx.Done():
					t.Fatal("run did not dispatch to the isolated executor")
				case id := <-dispatch:
					require.NoError(t, waitForFixtureExecution(ctx, db, id.String()))
					var kind string
					var boundJob int64
					var readOnly bool
					require.NoError(t, db.QueryRow(ctx, `SELECT request.kind,target.job_id,target.read_only
                        FROM execution_requests request JOIN execution_pipeline_connector_targets target ON request.id=target.request_id
                        WHERE request.id=$1`, id).Scan(&kind, &boundJob, &readOnly))
					require.Equal(t, "delegated_pipeline_connector", kind)
					require.Equal(t, jobID, boundJob)
					require.True(t, readOnly)
					if entry.replay {
						bound, err := replay.checkHandoff(ctx, id.String(), name)
						require.NoError(t, err)
						require.True(t, bound)
					}
					switch tc.change {
					case "config":
						_, err = db.Exec(ctx, `UPDATE data_sources SET config=jsonb_set(config,'{database}','"wrong-fixture-db"')
                            WHERE organization_id=10 AND slug=$1`, source.slug)
					case "credential":
						_, err = db.Exec(ctx, `UPDATE credentials SET updated_at=clock_timestamp() WHERE id=(
                            SELECT credential_id FROM data_sources WHERE organization_id=10 AND slug=$1)`, source.slug)
					}
					require.NoError(t, err)
					_, err = isolated.Process(ctx, id)
					require.NoError(t, err)
					var sealed []byte
					require.NoError(t, db.QueryRow(ctx, "SELECT result_ciphertext FROM execution_requests WHERE id=$1", id).Scan(&sealed))
					raw, err := cipher.Decrypt(sealed)
					require.NoError(t, err)
					var response struct {
						Code   string `json:"error_code"`
						Detail string `json:"public_detail"`
					}
					require.NoError(t, json.Unmarshal(raw, &response))
					require.Equal(t, wantCode, response.Code, response.Detail)
					require.NotContains(t, string(raw), source.password)
					if wantCode == "" {
						require.Contains(t, string(raw), source.marker)
						require.Contains(t, string(raw), `"fixture_position":1`)
					} else {
						require.NotContains(t, string(raw), source.marker)
					}
				}
				workErr := <-done
				var timeline string
				if entry.replay {
					timeline = replay.checkOutcome(t, replayJob, workErr, wantError, wantStatus)
				} else {
					var status string
					require.NoError(t, db.QueryRow(ctx, "SELECT status,timeline::text FROM pipeline_runs WHERE worker_job_id=$1", jobID).Scan(&status, &timeline))
					require.ErrorIs(t, workErr, wantError, timeline)
					require.Equal(t, wantStatus, status, timeline)
					if wantError != nil {
						var closures int
						require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM pipeline_run_logical_closures
                            WHERE project_environment_id=$1 AND root_run_slug=$2`, pipelineID, name).Scan(&closures))
						require.Zero(t, closures)
					}
				}
				require.NotContains(t, timeline, source.password)
				if wantCode != "" {
					require.NotContains(t, timeline, source.marker)
				}
				var history int
				require.NoError(t, db.QueryRow(ctx, "SELECT count(*) FROM query_executions WHERE query_id=$1", entry.query).Scan(&history))
				require.Equal(t, wantHistory, history)
				require.Equal(t, tc.connections, proxy.connections.Load())
				require.Equal(t, tc.connections, proxy.begins.Load())
				require.Equal(t, tc.statements, proxy.statements.Load())
				if usesPrepare {
					prepares := tc.statements
					if tc.change == "prepare" {
						prepares++
					}
					require.Equal(t, prepares, proxy.prepares.Load())
				}
				require.Equal(t, tc.rows, proxy.rows.Load())
			})
		}
	}
}

type queuedSQLProxy struct {
	port                                            int
	connections, begins, prepares, statements, rows atomic.Int32
}

func newQueuedSQLProxy(t *testing.T, ctx context.Context, upstream string, relay func(proxy *queuedSQLProxy, client, server net.Conn)) *queuedSQLProxy {
	t.Helper()
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	address, ok := listener.Addr().(*net.TCPAddr)
	require.True(t, ok)
	proxy := &queuedSQLProxy{port: address.Port}
	finished := make(chan struct{})
	t.Cleanup(func() {
		_ = listener.Close()
		<-finished
	})
	go func() {
		defer close(finished)
		client, err := listener.Accept()
		if err != nil {
			return
		}
		defer func() { _ = client.Close() }()
		proxy.connections.Add(1)
		server, err := (&net.Dialer{}).DialContext(ctx, "tcp4", upstream)
		if err != nil {
			t.Errorf("connect to disposable SQL provider: %v", err)
			return
		}
		defer func() { _ = server.Close() }()
		stop := context.AfterFunc(ctx, func() {
			_ = client.Close()
			_ = server.Close()
		})
		defer stop()
		relay(proxy, client, server)
	}()
	return proxy
}
