package e2e

import (
	"context"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/pipelinewebhooksvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

const queuedSinkInsert = "INSERT INTO queued_write_fixture (value) SELECT value FROM input"

type queuedSQLSinkFixture struct {
	kind               model.DataSourceType
	credentialType     credentialssvc.StaticCredentialType
	pipelineID         int64
	config             []byte
	username, password string
	upstream           string
	read, replayRead   string
	replayWrite        string
	replayReturning    bool
	relay              func(*testing.T, net.Conn, net.Conn, *queuedSQLProxy, *atomic.Int32, string, func() error)
	countWrites        func(context.Context) (int, error)
}

func checkQueuedSQLSink(t *testing.T, db, executorDB *pgxpool.Pool, stack *datasourcee2e.Stack,
	fixture queuedSQLSinkFixture, queuedExecutor *queriessvc.ConnectorExecutor, pipelines pipelinesvc.Service,
	webhooks *pipelinewebhooksvc.Service, webhookCipher crypto.CredentialCipher,
	request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	name := fixture.kind.String() + "-sink"
	source, sink := name+"-input", name+"-provider"
	path := "/organizations/first/projects/visible/environments/queued-" + name + "-qa/pipelines/queued-" + name + "-read:execute"
	ctx := t.Context()
	payload, err := json.Marshal(map[string]string{"username": fixture.username, "password": fixture.password})
	require.NoError(t, err)
	for _, dataSource := range []string{source, sink} {
		credential, err := stack.Credentials.CreateStaticSecret(ctx, credentialssvc.CreateStaticSecretParams{
			Owner:          credentialssvc.CredentialOwner{OrgSlug: "first", DataSourceSlug: slug.Slug(dataSource)},
			CredentialType: fixture.credentialType, PlaintextJSON: payload,
		})
		require.NoError(t, err)
		_, err = db.Exec(ctx, `INSERT INTO data_sources (organization_id,credential_id,name,slug,type,is_active,config,read_only)
			SELECT 10,id,$1,$1,$5,true,$2,$3 FROM credentials WHERE organization_id=10 AND slug=$4`,
			dataSource, fixture.config, dataSource == source, credential.Slug, fixture.kind.String())
		require.NoError(t, err)
	}
	query := func(statement string) string {
		t.Helper()
		data, err := json.Marshal(map[string]string{"type": fixture.kind.String(), "sql": statement})
		require.NoError(t, err)
		return string(data)
	}
	pipelineID := fixture.pipelineID
	seedQueuedReadPipeline(t, db, pipelineID, fixture.kind, name, source, "sql", query(fixture.read))
	replay := newQueuedReadReplayFixture(t, db, webhooks, webhookCipher, pipelineID, name, "sql", query(fixture.replayRead))
	sinkStep := func(statement string) string {
		return `[{"kind":"sink","slug":"publish","sink":{"input":"read","data_source_ref":"destination","operation_type":"sql",
        "input_contract":{"name":"sink-rows","representation":"rows","fields":[{"name":"value","type":"string","required":true}]},
        "idempotency_class":"deduplicated_by_ledger",
		"operation_inline":` + query(statement) + `}}]`
	}
	_, err = db.Exec(ctx, `
UPDATE pipeline_specs SET spec_jsonb=jsonb_set(spec_jsonb,'{steps}',spec_jsonb->'steps' || $3::jsonb) WHERE id=$1;
UPDATE pipeline_versions SET spec_jsonb=jsonb_set(spec_jsonb,'{steps}',spec_jsonb->'steps' || $3::jsonb) WHERE id=$1;
UPDATE pipeline_versions SET spec_jsonb=jsonb_set(spec_jsonb,'{steps}',spec_jsonb->'steps' || $4::jsonb) WHERE id=$1::bigint+100;
INSERT INTO data_source_refs (id,slug,name,data_source_type,required_capabilities,pipeline_spec_id)
		VALUES ($1::bigint+200,'destination','Fixture destination',$5,ARRAY['pipeline_sink'],$1);
INSERT INTO data_source_bindings (project_environment_id,data_source_ref_id,data_source_id,organization_id,project_id,pipeline_spec_id)
    SELECT $1,$1::bigint+200,id,10,11,$1 FROM data_sources WHERE slug=$2 AND organization_id=10;`,
		pgx.QueryExecModeSimpleProtocol, pipelineID, sink, sinkStep(queuedSinkInsert), sinkStep(fixture.replayWrite), fixture.kind.String())
	require.NoError(t, err)

	logger := slog.New(slog.DiscardHandler)
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	dispatch := make(proposalDispatchFixture, 1)
	broker, err := executionbroker.New(stack.Txm, cipher, dispatch, 12*time.Second, nil, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	isolated, err := executionbroker.New(postgres.NewTransactionManager(executorDB), cipher, dispatch, 12*time.Second,
		connector.NewConnectorWithTransportPolicy(connector.NewConnector, true), logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	previousExecutor := *queuedExecutor
	*queuedExecutor = broker
	t.Cleanup(func() {
		*queuedExecutor = previousExecutor
		require.NoError(t, isolated.Close())
		require.NoError(t, broker.Close())
	})
	worker := consumer.NewPipelineRunExecutionWorker(pipelines, logger)
	for _, entry := range []struct {
		name   string
		replay bool
	}{{"manual", false}, {"replay", true}} {
		for _, tc := range []struct {
			name, runStatus, ledger string
			writes                  int32
		}{
			{"confirmed", "succeeded", "succeeded", 1},
			{"revoked-after-prepare", "canceled", "in_progress", 0},
			{"revoked-after-commit", "canceled", "in_progress", 1},
			{"lost-ack", "failed", "in_progress", 1},
			{"changed-config-after-handoff", "canceled", "in_progress", 0},
			{"rotated-credential-after-handoff", "canceled", "in_progress", 0},
			{"executor-exit", "failed", "in_progress", 1},
			{"executor-exit-timeout", "failed", "in_progress", 1},
		} {
			if fixture.kind != model.DataSourceTypePostgres && strings.HasPrefix(tc.name, "executor-exit") {
				continue
			}
			if tc.name == "executor-exit-timeout" && !entry.replay {
				continue
			}
			t.Run(entry.name+"-"+tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()
				token := issueToken(t, entry.replay)
				var returnedRows atomic.Int32
				proxy := newQueuedSQLProxy(t, ctx, fixture.upstream, func(proxy *queuedSQLProxy, client, server net.Conn) {
					fixture.relay(t, client, server, proxy, &returnedRows, tc.name, func() error {
						_, err := db.Exec(ctx, "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(token))
						return err
					})
				})
				_, err := db.Exec(ctx, `UPDATE data_sources SET config=jsonb_set(jsonb_set($1::jsonb,'{host}','"127.0.0.1"'),'{port}',to_jsonb($2::int))
					WHERE organization_id=10 AND slug=$3`, fixture.config, proxy.port, sink)
				require.NoError(t, err)
				countWrites := func() int {
					t.Helper()
					count, err := fixture.countWrites(ctx)
					require.NoError(t, err)
					return count
				}
				before := countWrites()
				run := entry.name + "-" + name + "-" + tc.name
				var jobID int64
				var work func() error
				if entry.replay {
					job := replay.enqueue(t, run, token, true, request)
					jobID = job.ID
					work = func() error { return replay.worker.Work(ctx, job) }
				} else {
					request(t, http.MethodPost, path, token, `{"run_slug":"`+run+`"}`, http.StatusAccepted)
					job := &river.Job[jobs.PipelineRunExecutionArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
					require.NoError(t, db.QueryRow(ctx, `UPDATE river_job job SET state='running' FROM pipeline_runs run
                        WHERE run.worker_job_id=job.id AND run.project_environment_id=$1 AND run.run_slug=$2 RETURNING job.id,job.args,job.queue`, pipelineID, run).
						Scan(&job.ID, &job.EncodedArgs, &job.Queue))
					require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
					jobID = job.ID
					work = func() error { return worker.Work(ctx, job) }
				}
				done := make(chan error, 1)
				go func() { done <- work() }()
				var timedOutRequest uuid.UUID
				for _, slug := range []string{source, sink} {
					select {
					case err := <-done:
						var timeline string
						require.NoError(t, db.QueryRow(ctx, "SELECT timeline::text FROM pipeline_runs WHERE worker_job_id=$1", jobID).Scan(&timeline))
						t.Fatalf("run stopped before %s dispatch: %v\n%s", slug, err, timeline)
					case <-ctx.Done():
						t.Fatalf("run did not dispatch to %s", slug)
					case id := <-dispatch:
						require.NoError(t, waitForFixtureExecution(ctx, db, id.String()))
						var destination string
						require.NoError(t, db.QueryRow(ctx, `SELECT ds.slug FROM execution_pipeline_connector_targets target JOIN data_sources ds ON ds.id=target.source_id
                            WHERE target.request_id=$1 AND target.job_id=$2`, id, jobID).Scan(&destination))
						require.Equal(t, slug, destination)
						if slug == sink {
							switch tc.name {
							case "changed-config-after-handoff":
								_, err := db.Exec(ctx, `UPDATE data_sources SET config=jsonb_set(config,'{database}','"wrong-fixture-db"')
                                    WHERE organization_id=10 AND slug=$1`, sink)
								require.NoError(t, err)
							case "rotated-credential-after-handoff":
								_, err := db.Exec(ctx, `UPDATE credentials SET updated_at=clock_timestamp() WHERE id=(
                                    SELECT credential_id FROM data_sources WHERE organization_id=10 AND slug=$1)`, sink)
								require.NoError(t, err)
							}
						}
						if slug == sink && strings.HasPrefix(tc.name, "executor-exit") {
							exitPostgresSinkExecutor(t, ctx, executorDB, id)
							require.Equal(t, before+1, countWrites())
							if tc.name == "executor-exit-timeout" {
								timedOutRequest = id
								continue
							}
							expired, err := db.Exec(ctx, `UPDATE execution_requests SET lease_expires_at=clock_timestamp()-interval '1 second'
                            WHERE id=$1 AND state='running' AND result_ciphertext IS NULL`, id)
							require.NoError(t, err)
							require.EqualValues(t, 1, expired.RowsAffected(), "executor exited before recording the result")
						}
						_, err := isolated.Process(ctx, id)
						require.NoError(t, err)
						if tc.name == "executor-exit" && slug == sink {
							var state string
							require.NoError(t, db.QueryRow(ctx, "SELECT state FROM execution_requests WHERE id=$1", id).Scan(&state))
							require.Equal(t, "ambiguous", state)
						}
					}
				}
				if tc.runStatus == "canceled" {
					require.ErrorIs(t, <-done, authorization.ErrQueuedAuthorityLost)
				} else {
					require.NoError(t, <-done)
				}
				if timedOutRequest != uuid.Nil {
					var changed bool
					require.NoError(t, db.QueryRow(ctx, `SELECT state='running' AND cancel_requested_at IS NOT NULL
                        AND lease_expires_at <= clock_timestamp() AND result_ciphertext IS NULL FROM execution_requests WHERE id=$1`, timedOutRequest).Scan(&changed))
					require.True(t, changed, "waiting expired before the broker received a result")
					_, err := isolated.Process(ctx, timedOutRequest)
					require.NoError(t, err)
				}
				var status, ledger string
				var raw []byte
				require.NoError(t, db.QueryRow(ctx, `SELECT run.status,run.timeline,effect.state
                    FROM pipeline_runs run JOIN pipeline_sink_effects effect ON (effect.project_environment_id,effect.run_slug)=(run.project_environment_id,run.source_root_run_slug)
                    WHERE run.worker_job_id=$1 AND effect.sink_step_slug='publish'`, jobID).Scan(&status, &raw, &ledger))
				require.Equal(t, tc.runStatus, status, string(raw))
				require.Equal(t, tc.ledger, ledger)
				require.NotContains(t, string(raw), fixture.password)
				require.Equal(t, before+int(tc.writes), countWrites())
				if tc.runStatus == "failed" {
					if entry.replay {
						checkReplayOutcome := func() {
							t.Helper()
							var decision string
							var retries int
							require.NoError(t, db.QueryRow(ctx, `SELECT delivery.decision_reason,(SELECT count(*) FROM river_job job
                            WHERE job.kind='pipeline_webhook_delivery' AND job.args->>'receiver_id'=$1 AND job.args->>'delivery_id'=$2
                                AND (job.args->>'run_attempt')::int > 2) FROM pipeline_webhook_deliveries delivery
                            WHERE delivery.receiver_id=$1 AND delivery.delivery_id=$2`, replay.receiver, run).Scan(&decision, &retries))
							require.Equal(t, "provider_outcome_uncertain", decision)
							require.Zero(t, retries)
						}
						checkReplayOutcome()
						require.ErrorIs(t, work(), authorization.ErrQueuedAuthorityLost, "the completed replay no longer has a running attempt")
						checkReplayOutcome()
					} else {
						require.NoError(t, work())
					}
					var timeline pipelinerun.RunTimeline
					require.NoError(t, json.Unmarshal(raw, &timeline))
					require.NotNil(t, timeline.Failure)
					require.Equal(t, pipelinerun.FailureReasonCodeSinkAcknowledgementUncertain, timeline.Failure.ReasonCode)
					require.True(t, timeline.Failure.OutcomeUncertain)
					require.True(t, timeline.Failure.AutomaticRetryProhibited)
					require.Empty(t, dispatch)
					require.Equal(t, before+int(tc.writes), countWrites())
				}
				require.Equal(t, tc.writes, proxy.statements.Load())
				require.Equal(t, tc.writes, proxy.rows.Load(), "acknowledgements observed by the proxy")
				if entry.replay && fixture.replayReturning {
					require.Equal(t, tc.writes, returnedRows.Load())
				}
				if strings.HasSuffix(tc.name, "after-handoff") {
					require.Zero(t, proxy.connections.Load())
				}
			})
		}
	}
}
