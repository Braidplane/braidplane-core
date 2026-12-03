package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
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
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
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

func checkQueuedFTPSink(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, streaming bool,
	pipelines pipelinesvc.Service, webhooks *pipelinewebhooksvc.Service, webhookCipher crypto.CredentialCipher,
	queuedExecutor *queriessvc.ConnectorExecutor, request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	pipelineID, name, format := int64(9751), "ftp-sink", "csv"
	contract := `{"name":"transfer-rows","representation":"rows","fields":[{"name":"qualified_id","type":"string","required":true}]}`
	if streaming {
		pipelineID, name, format = 9761, "ftp-stream", "file"
		contract = `{"name":"transfer-file","representation":"file"}`
	}
	source, sink := name+"-input", name+"-target"
	path := fmt.Sprintf("/organizations/first/projects/visible/environments/queued-%s-qa/pipelines/queued-%s-read:execute", name, name)
	read := fmt.Sprintf(`{"type":"ftp","operation":"read","path":"nested/fixture.csv","format":%q}`, format)
	write := fmt.Sprintf(`{"type":"ftp","operation":"write","path":"unused.csv","format":%q,"content":"{{input}}"}`, format)
	sinkStep := fmt.Sprintf(`[{"kind":"sink","slug":"publish","sink":{"input":"read","data_source_ref":"destination","operation_type":"ftp",
        "input_contract":%s,"idempotency_class":"deduplicated_by_ledger","operation_ref":"ftp-write","config":{"path":"deliver/target.csv","format":%q}}}]`, contract, format)
	config := func(port int) string {
		return fmt.Sprintf(`{"host":"127.0.0.1","port":%d,"base_path":"/exports","allow_private_hosts":true}`, port)
	}
	for _, ds := range []string{source, sink} {
		credential, err := stack.Credentials.CreateStaticSecret(t.Context(), credentialssvc.CreateStaticSecretParams{
			Owner:          credentialssvc.CredentialOwner{OrgSlug: "first", DataSourceSlug: slug.Slug(ds)},
			CredentialType: credentialssvc.StaticCredentialTypeFTP,
			PlaintextJSON:  []byte(`{"username":"synthetic-ftp-user","password":"synthetic-ftp-password"}`),
		})
		require.NoError(t, err)
		_, err = db.Exec(t.Context(), `INSERT INTO data_sources (organization_id,credential_id,name,slug,type,is_active,config,read_only)
            SELECT 10,id,$1,$1,'ftp',true,$2,$3 FROM credentials WHERE organization_id=10 AND slug=$4`, ds, config(21), ds == source, credential.Slug)
		require.NoError(t, err)
	}
	seedQueuedReadPipeline(t, db, pipelineID, model.DataSourceTypeFTP, name, source, "ftp", read)
	replay := newQueuedReadReplayFixture(t, db, webhooks, webhookCipher, pipelineID, name, "ftp", read)
	_, err := db.Exec(t.Context(), `
UPDATE pipeline_specs SET spec_jsonb=jsonb_set(spec_jsonb,'{steps}',spec_jsonb->'steps' || $3::jsonb) WHERE id=$1;
UPDATE pipeline_versions SET spec_jsonb=jsonb_set(spec_jsonb,'{steps}',spec_jsonb->'steps' || $3::jsonb) WHERE id IN ($1,$1::bigint+100);
INSERT INTO data_source_refs (id,slug,name,data_source_type,required_capabilities,pipeline_spec_id)
    VALUES ($1::bigint+200,'destination','FTP destination','ftp',ARRAY['pipeline_sink'],$1);
INSERT INTO data_source_bindings (project_environment_id,data_source_ref_id,data_source_id,organization_id,project_id,pipeline_spec_id)
    SELECT $1,$1::bigint+200,id,10,11,$1 FROM data_sources WHERE slug=$2 AND organization_id=10;
INSERT INTO queries (id,data_source_id,slug,name,data)
    SELECT $1::bigint+200,id,'ftp-write','FTP write',jsonb_build_object('statement',$4::text) FROM data_sources WHERE slug=$2 AND organization_id=10;
INSERT INTO query_parameters (query_id,slug,name,data_type,is_required) VALUES ($1::bigint+200,'input','Input','text',true)`,
		pgx.QueryExecModeSimpleProtocol, pipelineID, sink, sinkStep, write)
	require.NoError(t, err)
	if streaming {
		_, err := db.Exec(t.Context(), `UPDATE pipeline_specs SET spec_jsonb=jsonb_set(spec_jsonb,'{steps,0,query,output_contract}',$2::jsonb) WHERE id=$1;
            UPDATE pipeline_versions SET spec_jsonb=jsonb_set(spec_jsonb,'{steps,0,query,output_contract}',$2::jsonb) WHERE id=$1;
            UPDATE pipeline_versions SET spec_jsonb=jsonb_set(spec_jsonb,'{steps,2,query,output_contract}',$2::jsonb) WHERE id=$1::bigint+100`,
			pgx.QueryExecModeSimpleProtocol, pipelineID, contract)
		require.NoError(t, err)
	}

	logger := slog.New(slog.DiscardHandler)
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	dispatch := make(proposalDispatchFixture, 1)
	broker, err := executionbroker.New(stack.Txm, cipher, dispatch, 10*time.Second, nil, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	isolated, err := executionbroker.New(postgres.NewTransactionManager(proposalExecutorPool(t, db)), cipher, dispatch, 10*time.Second,
		connector.NewConnectorWithTransportPolicy(connector.NewConnector, true), logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	previous := *queuedExecutor
	*queuedExecutor = broker
	t.Cleanup(func() {
		*queuedExecutor = previous
		require.NoError(t, isolated.Close())
		require.NoError(t, broker.Close())
	})
	worker := consumer.NewPipelineRunExecutionWorker(pipelines, logger)
	const body = "qualified_id\n" + ftpReadMarker + "\n"
	type testCase struct {
		name, status   string
		logins, stores int32
		body           string
		uncertain      bool
	}
	cases := []testCase{
		{"confirmed", "succeeded", 1, 1, body, false},
		{"rejected", "failed", 1, 1, "", false},
		{"partial", "failed", 1, 1, "qual", true},
		{"lost-final", "failed", 1, 1, body, true},
		{"lost-preliminary", "failed", 1, 1, "", true},
		{"write-revoked-before-data-dial", "canceled", 1, 0, "", false},
		{"revoked-before-upload", "canceled", 1, 1, "", false},
		{"revoked-after-store", "canceled", 1, 1, body, false},
		{"changed-base-after-handoff", "canceled", 0, 0, "", false},
		{"rotated-credential-after-handoff", "canceled", 0, 0, "", false},
		{"source-write-denied", "canceled", 0, 0, "", false},
	}
	if streaming {
		cases = []testCase{
			{"confirmed", "succeeded", 1, 1, body, false},
			{"rejected", "failed", 1, 1, "", false},
			{"staging-partial-cleaned", "failed", 2, 1, "qual", false},
			{"staging-partial-retained", "failed", 2, 1, "qual", true},
			{"rename-rejected", "failed", 2, 1, body, false},
			{"lost-rename", "failed", 1, 1, body, true},
			{"revoked-after-store", "canceled", 1, 1, body, false},
			{"revoked-before-rename-to", "canceled", 1, 1, body, false},
			{"revoked-after-rename", "canceled", 1, 1, body, false},
			{"revoked-before-cleanup", "canceled", 1, 1, "qual", false},
			{"revoked-during-cleanup-login", "canceled", 2, 1, "qual", false},
			{"changed-base-after-handoff", "canceled", 0, 0, "", false},
			{"rotated-credential-after-handoff", "canceled", 0, 0, "", false},
			{"source-incomplete", "failed", 0, 0, "", false},
			{"source-revoked", "canceled", 0, 0, "", false},
		}
	}
	for _, entry := range []struct {
		name   string
		replay bool
	}{{"manual", false}, {"replay", true}} {
		for _, tc := range cases {
			t.Run(entry.name+"-"+tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()
				token := issueToken(t, entry.replay)
				revoke := func() error {
					_, err := db.Exec(ctx, "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(token))
					return err
				}
				sourceCalls, sinkCalls := new(ftpProviderCalls), new(ftpProviderCalls)
				var sourceScenario string
				switch tc.name {
				case "source-incomplete":
					sourceScenario = "saved-read-incomplete-transfer"
				case "source-revoked":
					sourceScenario = "saved-read-revoked-during-response"
				}
				sourcePort := serveDelegatedFTP(t, ctx, sourceScenario, revoke, sourceCalls, nil)
				var stores, renameFrom, deletes atomic.Int32
				var saved, temporary, published atomic.Value
				var stagedPresent atomic.Bool
				const target = "/exports/deliver/target.csv"
				store := func(path string, data net.Conn, reply func(string)) bool {
					stores.Add(1)
					if streaming {
						assert.True(t, strings.HasPrefix(path, "/exports/deliver/.braidplane-stream-") && strings.HasSuffix(path, ".part"), path)
						temporary.Store(path)
					} else {
						assert.Equal(t, target, path)
					}
					switch tc.name {
					case "rejected":
						reply("550 target unavailable")
						return true
					case "lost-preliminary":
						saved.Store("")
						return false
					case "revoked-before-upload":
						if err := revoke(); err != nil {
							t.Errorf("expire the fixture grant: %v", err)
							return false
						}
					}
					reply("150 data ready")
					stagedPresent.Store(streaming)
					if strings.Contains(tc.name, "partial") || strings.Contains(tc.name, "cleanup") {
						prefix := make([]byte, len(tc.body))
						if _, err := io.ReadFull(data, prefix); err != nil {
							t.Errorf("receive FTP prefix: %v", err)
							return false
						}
						saved.Store(string(prefix))
						if tc.name == "revoked-before-cleanup" {
							if err := revoke(); err != nil {
								t.Errorf("expire the fixture grant: %v", err)
								return false
							}
						}
						reply("426 incomplete transfer")
						return true
					}
					body, err := io.ReadAll(data)
					if err != nil {
						t.Errorf("receive FTP payload: %v", err)
						return false
					}
					saved.Store(string(body))
					if tc.name == "lost-final" {
						return false
					}
					if tc.name == "revoked-after-store" {
						if err := revoke(); err != nil {
							t.Errorf("expire the fixture grant: %v", err)
							return false
						}
					}
					reply("226 transfer complete")
					return true
				}
				var commands []func(string, string, func(string)) bool
				if streaming {
					commands = append(commands, func(verb, arg string, reply func(string)) bool {
						switch verb {
						case "RNFR":
							renameFrom.Add(1)
							assert.Equal(t, temporary.Load(), arg)
							if tc.name == "revoked-before-rename-to" {
								if err := revoke(); err != nil {
									t.Errorf("expire the fixture grant: %v", err)
									return false
								}
							}
							reply("350 ready to rename")
						case "RNTO":
							assert.Equal(t, target, arg)
							if tc.name == "rename-rejected" {
								reply("553 destination unavailable")
								return true
							}
							assert.True(t, stagedPresent.Swap(false))
							published.Store(saved.Load())
							if tc.name == "lost-rename" {
								return false
							}
							if tc.name == "revoked-after-rename" {
								if err := revoke(); err != nil {
									t.Errorf("expire the fixture grant: %v", err)
									return false
								}
							}
							reply("250 rename complete")
						case "DELE":
							deletes.Add(1)
							assert.Equal(t, temporary.Load(), arg)
							if tc.name == "staging-partial-cleaned" || tc.name == "rename-rejected" {
								assert.True(t, stagedPresent.Swap(false))
								reply("250 temporary file deleted")
							} else {
								reply("450 temporary file retained")
							}
						}
						return true
					})
				}
				sinkPort := serveDelegatedFTP(t, ctx, tc.name, revoke, sinkCalls, store, commands...)
				_, err := db.Exec(ctx, `UPDATE data_sources SET config=CASE WHEN slug=$1 THEN $3::jsonb ELSE $4::jsonb END
                    WHERE organization_id=10 AND slug IN ($1,$2)`, source, sink, config(sourcePort), config(sinkPort))
				require.NoError(t, err)
				targets := []string{source, sink}
				if sourceScenario != "" {
					targets = targets[:1]
				}
				const releaseCount = `SELECT count(*) FROM events WHERE organization_id=10 AND entity_slug=$1
                    AND entity_type='data_source' AND event_class='security_audit' AND action='read' AND metadata->>'operation'='runtime'`
				var beforeReleases int
				if tc.name == "source-write-denied" {
					const sourceWrite = `{"type":"ftp","operation":"read","Operation":"write","path":"nested/fixture.csv","content":"wrong stage"}`
					_, err := db.Exec(ctx, `UPDATE data_sources SET read_only=false WHERE organization_id=10 AND slug=$2;
                        UPDATE queries SET data=jsonb_set(data,'{statement}',to_jsonb($3::text)) WHERE id IN ($1,$1::bigint+100)`,
						pgx.QueryExecModeSimpleProtocol, pipelineID, source, sourceWrite)
					require.NoError(t, err)
					t.Cleanup(func() {
						_, err := db.Exec(context.WithoutCancel(ctx), `UPDATE data_sources SET read_only=true WHERE organization_id=10 AND slug=$2;
                            UPDATE queries SET data=jsonb_set(data,'{statement}',to_jsonb($3::text)) WHERE id IN ($1,$1::bigint+100)`,
							pgx.QueryExecModeSimpleProtocol, pipelineID, source, read)
						require.NoError(t, err)
					})
					require.NoError(t, db.QueryRow(ctx, releaseCount, source).Scan(&beforeReleases))
					targets = nil
				}
				run := entry.name + "-" + tc.name
				var jobID int64
				var work func() error
				if entry.replay {
					job := replay.enqueue(t, run, token, tc.uncertain, request)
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
				done := make(chan error, 1)
				go func() { done <- work() }()
				var sourceRequest string
				for _, ds := range targets {
					select {
					case err := <-done:
						var timeline string
						require.NoError(t, db.QueryRow(ctx, "SELECT timeline::text FROM pipeline_runs WHERE worker_job_id=$1", jobID).Scan(&timeline))
						t.Fatalf("run stopped before %s dispatch: %v\n%s", ds, err, timeline)
					case <-ctx.Done():
						t.Fatalf("run did not dispatch to %s", ds)
					case id := <-dispatch:
						require.NoError(t, waitForFixtureExecution(ctx, db, id.String()))
						var bound string
						require.NoError(t, db.QueryRow(ctx, `SELECT ds.slug FROM execution_pipeline_connector_targets target JOIN data_sources ds ON ds.id=target.source_id
                            WHERE target.request_id=$1 AND target.job_id=$2`, id, jobID).Scan(&bound))
						require.Equal(t, ds, bound)
						if ds == source {
							sourceRequest = id.String()
						}
						if ds == sink {
							switch tc.name {
							case "changed-base-after-handoff":
								_, err := db.Exec(ctx, `UPDATE data_sources SET config=jsonb_set(config,'{base_path}','"/foreign"') WHERE organization_id=10 AND slug=$1`, sink)
								require.NoError(t, err)
							case "rotated-credential-after-handoff":
								_, err := db.Exec(ctx, `UPDATE credentials SET updated_at=clock_timestamp() WHERE id=(SELECT credential_id FROM data_sources WHERE organization_id=10 AND slug=$1)`, sink)
								require.NoError(t, err)
							}
						}
						_, err := isolated.Process(ctx, id)
						require.NoError(t, err)
					}
				}
				if tc.status == "canceled" {
					require.ErrorIs(t, <-done, authorization.ErrQueuedAuthorityLost)
				} else {
					require.NoError(t, <-done)
				}
				var status, ledger string
				var raw []byte
				require.NoError(t, db.QueryRow(ctx, `SELECT run.status,coalesce(effect.state,''),run.timeline
                    FROM pipeline_runs run LEFT JOIN pipeline_sink_effects effect ON (effect.project_environment_id,effect.run_slug)=(run.project_environment_id,run.source_root_run_slug)
                        AND effect.sink_step_slug='publish' WHERE run.worker_job_id=$1`, jobID).Scan(&status, &ledger, &raw))
				require.Equal(t, tc.status, status, string(raw))
				wantLedger := "in_progress"
				if status == "succeeded" {
					wantLedger = "succeeded"
				}
				if len(targets) < 2 {
					wantLedger = ""
				}
				require.Equal(t, wantLedger, ledger)
				require.NotContains(t, string(raw), "synthetic-ftp-password")
				if tc.body != "" || tc.name == "lost-preliminary" || tc.name == "revoked-before-upload" {
					require.Equal(t, tc.body, saved.Load())
				} else {
					require.Nil(t, saved.Load())
				}
				if streaming {
					var retained, sealed int
					require.NoError(t, db.QueryRow(ctx, "SELECT count(*), count(*) FILTER (WHERE sealed) FROM retained_file_streams WHERE request_id=$1", sourceRequest).Scan(&retained, &sealed))
					require.Equal(t, retained, sealed)
					if sourceScenario != "" {
						require.Zero(t, retained)
					} else {
						require.Equal(t, 1, retained)
					}
					wantRename, wantDelete := int32(0), int32(0)
					switch tc.name {
					case "confirmed", "lost-rename", "revoked-after-rename":
						wantRename = 1
						require.Equal(t, tc.body, published.Load())
					default:
						require.Nil(t, published.Load())
					}
					if tc.name == "revoked-before-rename-to" || tc.name == "rename-rejected" {
						wantRename = 1
					}
					if strings.HasPrefix(tc.name, "staging-partial-") || tc.name == "rename-rejected" {
						wantDelete = 1
					}
					require.Equal(t, wantRename, renameFrom.Load())
					require.Equal(t, wantDelete, deletes.Load())
					switch tc.name {
					case "staging-partial-retained", "revoked-before-cleanup", "revoked-during-cleanup-login", "revoked-after-store", "revoked-before-rename-to":
						require.True(t, stagedPresent.Load())
					default:
						require.False(t, stagedPresent.Load())
					}
					if tc.name == "revoked-during-cleanup-login" {
						require.EqualValues(t, 1, sinkCalls.passwords.Load())
					}
				}
				if status == "failed" {
					var timeline pipelinerun.RunTimeline
					require.NoError(t, json.Unmarshal(raw, &timeline))
					require.NotNil(t, timeline.Failure)
					require.Equal(t, tc.uncertain, timeline.Failure.OutcomeUncertain)
					if tc.uncertain {
						require.Equal(t, pipelinerun.FailureReasonCodeSinkAcknowledgementUncertain, timeline.Failure.ReasonCode)
						require.True(t, timeline.Failure.AutomaticRetryProhibited)
						if entry.replay {
							replay.checkUncertainOutcome(t, ctx, run)
							require.ErrorIs(t, work(), authorization.ErrQueuedAuthorityLost)
							replay.checkUncertainOutcome(t, ctx, run)
						} else {
							require.NoError(t, work())
						}
					}
				}
				if len(targets) == 0 {
					require.Zero(t, sourceCalls.connections.Load())
					var releases int
					require.NoError(t, db.QueryRow(ctx, releaseCount, source).Scan(&releases))
					require.Equal(t, beforeReleases, releases)
				} else {
					require.EqualValues(t, 1, sourceCalls.reads.Load())
				}
				require.Equal(t, tc.logins, sinkCalls.connections.Load())
				require.Equal(t, tc.stores, stores.Load())
				require.Empty(t, dispatch)
			})
		}
	}
}
