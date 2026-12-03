package e2e

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	sqlconnector "github.com/Braidplane/braidplane-core/connector/sql"
	snowflake "github.com/Braidplane/braidplane-core/connector/sql/snowflake/client"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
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

func checkQueuedSnowflakeRead(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, pipelines pipelinesvc.Service, webhooks *pipelinewebhooksvc.Service,
	webhookCipher crypto.CredentialCipher, queuedExecutor *queriessvc.ConnectorExecutor,
	request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	// The GitHub replay fixture reserves version ID 9821.
	const pipelineID = 9812
	const source = "snowflake-queued"
	const path = "/organizations/first/projects/visible/environments/queued-snowflake-queued-qa/pipelines/queued-snowflake-queued-read:execute"
	const config = `{"account":"synthetic-account","database":"DB","schema":"PUBLIC","warehouse":"WH","role":"READER"}`
	const credentials = `{"auth_type":"password","username":"fixture-user","password":"fixture-snowflake-queued-password"}`
	const read = `{"type":"snowflake","sql":"SELECT ID FROM DB.PUBLIC.ORDERS WHERE ID >= 1 LIMIT 2"}`
	const replayRead = `{"type":"snowflake","sql":"SELECT ID FROM DB.PUBLIC.ORDERS WHERE ID >= {{count}} LIMIT 2"}`
	const fileContract = `{"name":"retained-snowflake","representation":"file"}`
	const sink = `[{"kind":"sink","slug":"publish","sink":{"input":"read","data_source_ref":"remote","operation_type":"snowflake",
        "input_contract":{"name":"snowflake-rows","representation":"rows","fields":[{"name":"ID","type":"integer","required":true}]},
        "idempotency_class":"unsafe","operation_inline":{"type":"snowflake","sql":"INSERT INTO DB.PUBLIC.REPORTS SELECT ID FROM input"}}}]`
	credential, err := stack.Credentials.CreateStaticSecret(t.Context(), credentialssvc.CreateStaticSecretParams{
		Owner:          credentialssvc.CredentialOwner{OrgSlug: "first", DataSourceSlug: source},
		CredentialType: credentialssvc.StaticCredentialTypeSnowflake,
		PlaintextJSON:  []byte(credentials),
	})
	require.NoError(t, err)
	_, err = db.Exec(t.Context(), `INSERT INTO data_sources (organization_id,credential_id,name,slug,type,is_active,read_only,config)
        SELECT 10,id,'Snowflake queued source',$1,'snowflake',true,false,$2::jsonb
        FROM credentials WHERE organization_id=10 AND slug=$3`, source, config, credential.Slug)
	require.NoError(t, err)
	seedQueuedReadPipeline(t, db, pipelineID, model.DataSourceTypeSnowflake, source, source, "snowflake", read)
	replay := newQueuedReadReplayFixture(t, db, webhooks, webhookCipher, pipelineID, source, "snowflake", replayRead)
	_, err = db.Exec(t.Context(), `UPDATE data_source_refs SET required_capabilities=ARRAY['pipeline_source','pipeline_sink'] WHERE id=$1`, pipelineID)
	require.NoError(t, err)
	var manualSpec, replaySpec string
	for id, spec := range map[int64]*string{pipelineID: &manualSpec, pipelineID + 100: &replaySpec} {
		require.NoError(t, db.QueryRow(t.Context(), "SELECT spec_jsonb::text FROM pipeline_versions WHERE id=$1", id).Scan(spec))
	}
	logger := slog.New(slog.DiscardHandler)
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	dispatch := make(proposalDispatchFixture, 1)
	control, err := executionbroker.New(stack.Txm, cipher, dispatch, 10*time.Second, nil, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	var active connector.NewConnectorFunc
	isolated, err := executionbroker.New(postgres.NewTransactionManager(proposalExecutorPool(t, db)), cipher, dispatch,
		10*time.Second, func(ctx context.Context, dataSource model.DataSourceType, config, credential []byte) (connector.Connector, error) {
			return active(ctx, dataSource, config, credential)
		}, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	previous := *queuedExecutor
	*queuedExecutor = control
	t.Cleanup(func() {
		*queuedExecutor = previous
		require.NoError(t, isolated.Close())
		require.NoError(t, control.Close())
	})
	worker := consumer.NewPipelineRunExecutionWorker(pipelines, logger)
	var stuckWorker bool
	for _, mode := range []string{"manual", "replay"} {
		for _, tc := range []struct {
			name, change, status string
			file, handoff        bool
			factories, calls     int32
		}{
			{"saved-table", "", "succeeded", false, true, 1, 1},
			{"retained-file", "", "succeeded", true, true, 1, 1},
			{"outside-database", "database", "canceled", false, false, 0, 0},
			{"provider-function", "function", "canceled", false, false, 0, 0},
			{"write-statement", "write", "canceled", false, false, 0, 0},
			{"sink-refused-after-read", "sink", "canceled", false, true, 1, 1},
			{"changed-configuration-at-claim", "config", "canceled", false, true, 0, 0},
			{"changed-credential-at-claim", "credential", "canceled", false, true, 0, 0},
			{"revoked-at-claim", "claim", "canceled", false, true, 0, 0},
			{"revoked-before-follow-up", "follow-up", "canceled", false, true, 1, 1},
			{"revoked-before-sealing", "after-file", "canceled", true, true, 1, 1},
			{"incomplete-rows", "partial", "failed", false, true, 1, 1},
			{"incomplete-file", "partial", "failed", true, true, 1, 1},
		} {
			t.Run(mode+"-"+tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()
				viaReplay := mode == "replay"
				statement, spec := read, manualSpec
				versionID, outputPath := int64(pipelineID), "{steps,0,query,output_contract}"
				if viaReplay {
					statement, spec, versionID, outputPath = replayRead, replaySpec, pipelineID+100, "{steps,2,query,output_contract}"
				}
				switch tc.change {
				case "database":
					statement = `{"type":"snowflake","sql":"SELECT ID FROM OTHER.PUBLIC.ORDERS"}`
				case "function":
					statement = `{"type":"snowflake","sql":"SELECT EXTERNAL_CALLBACK(ID) FROM ORDERS"}`
				case "write":
					statement = `{"type":"snowflake","sql":"DELETE FROM DB.PUBLIC.ORDERS"}`
				}
				if tc.file {
					statement = statement[:len(statement)-1] + `,"format":"file"}`
				}
				var versionSpec string
				require.NoError(t, db.QueryRow(ctx, `SELECT CASE WHEN $3::bool THEN jsonb_set($1::jsonb,$2::text[],$4::jsonb)
                    WHEN $5::bool THEN jsonb_set($1::jsonb,'{steps}',($1::jsonb)->'steps' || $6::jsonb)
                    ELSE $1::jsonb END::text`, spec, outputPath, tc.file, fileContract, tc.change == "sink", sink).Scan(&versionSpec))
				_, err := db.Exec(ctx, `
UPDATE pipeline_versions SET spec_jsonb=$2::jsonb WHERE id=$1;
UPDATE pipeline_specs SET spec_jsonb=$2::jsonb WHERE id=$1;
UPDATE queries SET data=jsonb_set(data,'{statement}',to_jsonb($3::text)) WHERE id=$1;
UPDATE data_sources SET config=$4::jsonb WHERE organization_id=10 AND slug=$5`,
					pgx.QueryExecModeSimpleProtocol, versionID, versionSpec, statement, config, source)
				require.NoError(t, err)
				token := issueToken(t, viaReplay)
				revoke := func() error {
					_, err := db.Exec(ctx, "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(token))
					return err
				}
				var factories, calls atomic.Int32
				active = func(ctx context.Context, ds model.DataSourceType, cfg, creds []byte) (connector.Connector, error) {
					factories.Add(1)
					assert.Equal(t, model.DataSourceTypeSnowflake, ds)
					assert.JSONEq(t, config, string(cfg))
					assert.JSONEq(t, credentials, string(creds))
					var clientConfig snowflake.Config
					var clientCredentials snowflake.Credentials
					if !assert.NoError(t, json.Unmarshal(cfg, &clientConfig)) || !assert.NoError(t, json.Unmarshal(creds, &clientCredentials)) {
						return nil, xerror.Unexpected().Detail("invalid fixture inputs")
					}
					client, err := snowflake.New(ctx, clientConfig, clientCredentials)
					if err != nil {
						return nil, err
					}
					_ = client.Close()
					fake := testutil.NewFakeSQLConnector()
					fake.ExecuteWithLimitsFn = func(ctx context.Context, raw json.RawMessage, params map[string]types.TypedParam, limits types.ExecutionLimits) (*result.ExecutionResult, error) {
						calls.Add(1)
						assert.JSONEq(t, statement, string(raw))
						assert.True(t, limits.ReadOnly, "a writable source still executes under read-only authority")
						if viaReplay {
							assert.EqualValues(t, 1, params["count"].Value)
						}
						return queuedSnowflakeFixtureResult(t, ctx, limits, tc.file, tc.change, revoke)
					}
					return fake, nil
				}
				run := mode + "-" + tc.name
				var jobID int64
				var work func() error
				if viaReplay {
					job := replay.enqueue(t, run, token, false, request)
					jobID, work = job.ID, func() error { return replay.worker.Work(ctx, job) }
				} else {
					request(t, http.MethodPost, path, token, `{"run_slug":"`+run+`"}`, http.StatusAccepted)
					job := &river.Job[jobs.PipelineRunExecutionArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
					require.NoError(t, db.QueryRow(ctx, `UPDATE river_job job SET state='running' FROM pipeline_runs run
                        WHERE run.worker_job_id=job.id AND run.project_environment_id=$1 AND run.run_slug=$2 RETURNING job.id,job.args,job.queue`, pipelineID, run).
						Scan(&job.ID, &job.EncodedArgs, &job.Queue))
					require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
					jobID, work = job.ID, func() error { return worker.Work(ctx, job) }
				}
				var requestID string
				var workErr error
				releases := func() int {
					var count int
					require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM events WHERE organization_id=10 AND entity_slug=$1
                        AND entity_type='data_source' AND event_class='security_audit' AND action='read'
                        AND metadata->>'operation'='runtime' AND metadata->>'outcome'='released'`, source).Scan(&count))
					return count
				}
				before := releases()
				if tc.handoff {
					done := make(chan struct{})
					go func() {
						defer close(done)
						workErr = work()
					}()
					defer func() {
						cancel()
						select {
						case <-done:
						case <-time.After(5 * time.Second):
							stuckWorker = true
							t.Error("Snowflake worker did not stop after cancellation")
						}
					}()
					select {
					case <-done:
						var timeline string
						require.NoError(t, db.QueryRow(ctx, "SELECT timeline::text FROM pipeline_runs WHERE worker_job_id=$1", jobID).Scan(&timeline))
						t.Fatalf("run stopped before Snowflake handoff: %v\n%s", workErr, timeline)
					case <-ctx.Done():
						t.Fatal("run did not dispatch to the Snowflake executor")
					case id := <-dispatch:
						require.NoError(t, waitForFixtureExecution(ctx, db, id.String()))
						requestID = id.String()
						var kind, ds string
						var readOnly bool
						require.NoError(t, db.QueryRow(ctx, `SELECT r.kind,ds.slug,target.read_only FROM execution_requests r
                            JOIN execution_pipeline_connector_targets target ON target.request_id=r.id
                            JOIN data_sources ds ON ds.id=target.source_id WHERE r.id=$1 AND target.job_id=$2`, requestID, jobID).Scan(&kind, &ds, &readOnly))
						require.Equal(t, "delegated_pipeline_connector", kind)
						require.Equal(t, source, ds)
						require.False(t, readOnly)
						switch tc.change {
						case "config":
							_, err := db.Exec(ctx, "UPDATE data_sources SET config=config || '{\"role\":\"OTHER\"}' WHERE organization_id=10 AND slug=$1", source)
							require.NoError(t, err)
						case "credential":
							_, err := db.Exec(ctx, "UPDATE credentials SET updated_at=updated_at+interval '1 second' WHERE organization_id=10 AND slug=$1", credential.Slug)
							require.NoError(t, err)
						case "claim":
							require.NoError(t, revoke())
						}
						_, err := isolated.Process(ctx, id)
						require.NoError(t, err)
					}
					select {
					case <-done:
					case <-dispatch:
						t.Fatal("unexpected Snowflake executor handoff after the source read")
					case <-ctx.Done():
						t.Fatal("Snowflake pipeline did not finish")
					}
				} else {
					workErr = work()
				}
				if tc.status == "canceled" {
					require.ErrorIs(t, workErr, authorization.ErrQueuedAuthorityLost)
				} else {
					require.NoError(t, workErr)
				}
				var status, timeline string
				require.NoError(t, db.QueryRow(ctx, "SELECT status,timeline::text FROM pipeline_runs WHERE worker_job_id=$1", jobID).Scan(&status, &timeline))
				require.Equal(t, tc.status, status, timeline)
				require.NotContains(t, timeline, "fixture-snowflake-queued-password")
				require.Equal(t, tc.factories, factories.Load())
				require.Equal(t, tc.calls, calls.Load())
				wantReleases := before
				if tc.handoff {
					wantReleases++
				}
				require.Equal(t, wantReleases, releases())
				require.Empty(t, dispatch)
				if tc.handoff {
					var retained, sealed int
					require.NoError(t, db.QueryRow(ctx, "SELECT count(*), count(*) FILTER (WHERE sealed) FROM retained_file_streams WHERE request_id=$1", requestID).Scan(&retained, &sealed))
					wantFiles := 0
					if tc.file && tc.status == "succeeded" {
						wantFiles = 1
					}
					require.Equal(t, wantFiles, retained)
					require.Equal(t, wantFiles, sealed)
				}
			})
			if stuckWorker {
				return
			}
		}
	}
}

func queuedSnowflakeFixtureResult(t *testing.T, ctx context.Context, limits types.ExecutionLimits, file bool, change string, revoke func() error) (*result.ExecutionResult, error) {
	t.Helper()
	partial := xerror.Unavailable(xerror.DataSource).Detail("synthetic Snowflake response ended early")
	if err := providercall.CheckDispatch(ctx); err != nil {
		return nil, err
	}
	if change == "follow-up" {
		if err := revoke(); err != nil {
			return nil, err
		}
		return nil, providercall.CheckDispatch(ctx)
	}
	if file {
		assert.Positive(t, limits.MaxFileBytes)
		output, err := sqlconnector.RetainQueryFile(ctx, limits, func(ctx context.Context, dst io.Writer) (sqlconnector.StreamResult, error) {
			stream, err := sqlconnector.NewRowStream(ctx, dst, []string{"ID"}, limits)
			if err != nil {
				return sqlconnector.StreamResult{}, err
			}
			if err := stream.WriteRow(map[string]any{"ID": 1}); err != nil {
				return sqlconnector.StreamResult{}, err
			}
			if change == "partial" {
				return sqlconnector.StreamResult{}, partial
			}
			if change == "after-file" {
				if err := revoke(); err != nil {
					return sqlconnector.StreamResult{}, err
				}
			}
			if err := providercall.Check(ctx); err != nil {
				return sqlconnector.StreamResult{}, err
			}
			return stream.Finish()
		})
		return result.NewSQLResult("snowflake", output, 0, err), nil
	}
	if change == "partial" {
		return result.NewSQLResult("snowflake", nil, 0, partial), nil
	}
	return result.NewSQLResult("snowflake", &result.SQLResult{Rows: []map[string]any{{"ID": 1}}, ColumnNames: []string{"ID"}, RowCount: 1}, 0, nil), nil
}
