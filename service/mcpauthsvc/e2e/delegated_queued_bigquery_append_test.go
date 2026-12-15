package e2e

import (
	"context"
	"encoding/json"
	"fmt"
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
	"google.golang.org/api/bigquery/v2"

	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/pipelinewebhooksvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	"github.com/Braidplane/braidplane-core/service/worker/producer"
)

func checkQueuedBigQueryAppend(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, providers credentialssvc.ProviderRegistry,
	schemaJobs producer.DataSourceSchemaImportProducer, pipelines pipelinesvc.Service, webhooks *pipelinewebhooksvc.Service,
	webhookCipher crypto.CredentialCipher, queuedExecutor *queriessvc.ConnectorExecutor,
	request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	const pipelineID = 9731
	const name, source, sink = "bigquery-append", "bigquery-append-static", "bigquery-append-oauth"
	const config = `{"project_id":"append-project","location":"EU","default_dataset":"analytics"}`
	const manualRead = `{"type":"bigquery","sql":"SELECT value FROM analytics.input_rows ORDER BY value LIMIT 2"}`
	const path = "/organizations/first/projects/visible/environments/queued-bigquery-append-qa/pipelines/queued-bigquery-append-read:execute"
	const sinkStep = `[{"kind":"sink","slug":"publish","sink":{"input":"read","data_source_ref":"destination","operation_type":"bigquery",
        "input_contract":{"name":"append-rows","representation":"rows","fields":[{"name":"value","type":"string","required":true}]},
        "idempotency_class":"deduplicated_by_ledger",
        "operation_inline":{"type":"bigquery","operation":"insert_rows","table":"orders","rows":"{{input}}"}}}]`
	fixture := newBigQueryProviderFixture(t, db, stack, providers, schemaJobs, name, config, false)
	previousExecutor := *queuedExecutor
	*queuedExecutor = fixture.control
	t.Cleanup(func() {
		*queuedExecutor = previousExecutor
		require.NoError(t, fixture.control.Close())
	})
	seedQueuedReadPipeline(t, db, pipelineID, model.DataSourceTypeBigQuery, name, source, "bigquery", manualRead)
	replay := newQueuedReadReplayFixture(t, db, webhooks, webhookCipher, pipelineID, name, "bigquery",
		`{"type":"bigquery","sql":"SELECT value FROM analytics.input_rows WHERE rank >= {{count}} ORDER BY value LIMIT 2"}`)
	_, err := db.Exec(t.Context(), `
UPDATE data_sources SET read_only=(slug=$3) WHERE organization_id=10 AND slug IN ($2,$3);
UPDATE pipeline_specs SET spec_jsonb=jsonb_set(spec_jsonb,'{steps}',spec_jsonb->'steps' || $4::jsonb) WHERE id=$1;
UPDATE pipeline_versions SET spec_jsonb=jsonb_set(spec_jsonb,'{steps}',spec_jsonb->'steps' || $4::jsonb) WHERE id IN ($1,$1::bigint+100);
INSERT INTO data_source_refs (id,slug,name,data_source_type,required_capabilities,pipeline_spec_id)
    VALUES ($1::bigint+200,'destination','Append destination','bigquery',ARRAY['pipeline_sink'],$1);
INSERT INTO data_source_bindings (project_environment_id,data_source_ref_id,data_source_id,organization_id,project_id,pipeline_spec_id)
    SELECT $1,$1::bigint+200,id,10,11,$1 FROM data_sources WHERE slug=$2 AND organization_id=10`,
		pgx.QueryExecModeSimpleProtocol, pipelineID, sink, source, sinkStep)
	require.NoError(t, err)
	worker := consumer.NewPipelineRunExecutionWorker(pipelines, slog.New(slog.DiscardHandler))
	for _, entry := range []struct {
		name   string
		replay bool
	}{{"manual", false}, {"replay", true}} {
		for _, tc := range []struct {
			name, runStatus, ledger string
			attempts, committed     int32
			uncertain               bool
		}{
			{"confirmed", "succeeded", "succeeded", 1, 2, false},
			{"all-rows-rejected", "failed", "in_progress", 1, 0, false},
			{"partial", "failed", "in_progress", 1, 1, true},
			{"lost-ack", "failed", "in_progress", 1, 2, true},
			{"lost-broker-ack", "failed", "in_progress", 1, 2, true},
			{"revoked-after-commit", "canceled", "in_progress", 1, 2, true},
			{"changed-project-after-handoff", "canceled", "in_progress", 0, 0, false},
			{"narrow-grant-after-handoff", "canceled", "in_progress", 0, 0, false},
			{"rotated-credential-after-handoff", "canceled", "in_progress", 0, 0, false},
			{"revoked-during-renewal", "canceled", "in_progress", 0, 0, false},
			{"confirmed-after-renewal", "succeeded", "succeeded", 1, 2, false},
			{"sql-job-as-sink", "canceled", "in_progress", 0, 0, false},
			{"append-as-source", "canceled", "none", 0, 0, false},
		} {
			if tc.name == "confirmed-after-renewal" && !entry.replay {
				continue
			}
			if entry.replay && tc.name == "append-as-source" {
				continue
			}
			t.Run(entry.name+"-"+tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()
				token := issueToken(t, entry.replay)
				run := entry.name + "-append-" + tc.name
				var attempts, committed, exchanges, queries atomic.Int32
				renew := tc.name == "revoked-during-renewal" || tc.name == "confirmed-after-renewal"
				revoke := func() {
					_, err := db.Exec(ctx, "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(token))
					assert.NoError(t, err)
				}
				handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch r.URL.Path {
					case "/token":
						assert.Equal(t, "oauth2.googleapis.com", r.Host)
						if r.Form.Get("grant_type") == "refresh_token" {
							assert.True(t, renew)
							assert.Equal(t, "fixture-refresh", r.Form.Get("refresh_token"))
							exchanges.Add(1)
							if tc.name == "revoked-during-renewal" {
								revoke()
							}
							_, _ = fmt.Fprint(w, `{"access_token":"oauth-renewed","expires_in":3600,"token_type":"Bearer"}`)
							return
						}
						assert.NotEmpty(t, r.Form.Get("assertion"))
						_, _ = fmt.Fprint(w, `{"access_token":"source-service-account","expires_in":3600,"token_type":"Bearer"}`)
					case "/v1/userinfo":
						assert.Equal(t, "confirmed-after-renewal", tc.name)
						assert.Equal(t, "Bearer oauth-renewed", r.Header.Get("Authorization"))
						_, _ = fmt.Fprint(w, `{"sub":"bigquery-account","email":"fixture@example.test","email_verified":true}`)
					case "/bigquery/v2/projects/append-project/datasets/analytics/tables/input_rows":
						assert.Equal(t, "Bearer source-service-account", r.Header.Get("Authorization"))
						_, _ = fmt.Fprint(w, `{"tableReference":{"projectId":"append-project","datasetId":"analytics","tableId":"input_rows"},"type":"TABLE","managedTableType":"NATIVE"}`)
					case "/bigquery/v2/projects/append-project/queries":
						queries.Add(1)
						assert.Equal(t, "Bearer source-service-account", r.Header.Get("Authorization"))
						_, _ = fmt.Fprint(w, `{"jobComplete":true,"jobReference":{"projectId":"append-project","jobId":"source-read","location":"EU"},"schema":{"fields":[{"name":"value","type":"STRING"}]},"totalRows":"2","rows":[{"f":[{"v":"one"}]},{"f":[{"v":"two"}]}]}`)
					case "/bigquery/v2/projects/append-project/datasets/analytics/tables/orders/insertAll":
						attempts.Add(1)
						assert.Equal(t, http.MethodPost, r.Method)
						assert.Equal(t, "bigquery.googleapis.com", r.Host)
						access := "Bearer oauth-initial"
						if tc.name == "confirmed-after-renewal" {
							access = "Bearer oauth-renewed"
						}
						assert.Equal(t, access, r.Header.Get("Authorization"))
						var rows bigquery.TableDataInsertAllRequest
						assert.NoError(t, json.NewDecoder(r.Body).Decode(&rows))
						if assert.Len(t, rows.Rows, 2) {
							assert.Equal(t, "one", rows.Rows[0].Json["value"])
							assert.Equal(t, "two", rows.Rows[1].Json["value"])
						}
						const kind = `"kind":"bigquery#tableDataInsertAllResponse"`
						const rejected = `"errors":[{"reason":"invalid","message":"synthetic private diagnostic"}]`
						switch tc.name {
						case "all-rows-rejected":
							_, _ = fmt.Fprint(w, `{`+kind+`,"insertErrors":[{"index":0,`+rejected+`},{"index":1,`+rejected+`}]}`)
						case "partial":
							committed.Add(1)
							_, _ = fmt.Fprint(w, `{`+kind+`,"insertErrors":[{"index":1,"errors":[{"reason":"backendError","message":"synthetic private diagnostic"}]}]}`)
						case "lost-ack":
							committed.Add(2)
							w.Header().Set("Content-Length", "512")
							_, _ = fmt.Fprint(w, `{"kind":`)
						default:
							committed.Add(2)
							if tc.name == "revoked-after-commit" {
								revoke()
							}
							_, _ = fmt.Fprint(w, `{`+kind+`}`)
						}
					default:
						t.Errorf("unexpected provider path %q", r.URL.Path)
						http.NotFound(w, r)
					}
				})
				fixture.provider.Store(&handler)
				defer fixture.provider.Store(nil)
				destinations := []string{source, sink}
				if renew {
					_, err := db.Exec(ctx, `UPDATE credential_oauth_grants SET access_token_expires_at=clock_timestamp()-interval '1 minute'
                        WHERE credential_id=(SELECT credential_id FROM data_sources WHERE organization_id=10 AND slug=$1)`, sink)
					require.NoError(t, err)
					defer func() {
						_, err := db.Exec(ctx, `UPDATE credential_oauth_grants SET access_token_expires_at=clock_timestamp()+interval '1 hour'
                            WHERE credential_id=(SELECT credential_id FROM data_sources WHERE organization_id=10 AND slug=$1)`, sink)
						require.NoError(t, err)
					}()
					if tc.name == "revoked-during-renewal" {
						destinations = []string{source}
					}
				}
				switch tc.name {
				case "sql-job-as-sink":
					const sqlJob = `{"type":"bigquery","operation":"query","sql":"DELETE FROM analytics.orders WHERE value = 'fixture'"}`
					versionID, step := int64(pipelineID), "1"
					if entry.replay {
						versionID, step = pipelineID+100, "3"
					}
					operationPath := []string{"steps", step, "sink", "operation_inline"}
					update := `UPDATE pipeline_versions SET spec_jsonb=jsonb_set(spec_jsonb,$2::text[],$3::jsonb) WHERE id=$1;
                        UPDATE pipeline_specs SET spec_jsonb=jsonb_set(spec_jsonb,$2::text[],$3::jsonb) WHERE id=$1`
					_, err := db.Exec(ctx, update, pgx.QueryExecModeSimpleProtocol, versionID, operationPath, sqlJob)
					require.NoError(t, err)
					t.Cleanup(func() {
						_, err := db.Exec(context.WithoutCancel(ctx), `UPDATE pipeline_versions SET spec_jsonb=jsonb_set(spec_jsonb,$2::text[],($3::jsonb)->0) WHERE id=$1;
                            UPDATE pipeline_specs SET spec_jsonb=jsonb_set(spec_jsonb,$2::text[],($3::jsonb)->0) WHERE id=$1`,
							pgx.QueryExecModeSimpleProtocol, versionID, operationPath[:2], sinkStep)
						require.NoError(t, err)
					})
					destinations = []string{source}
				case "append-as-source":
					const appendRows = `{"type":"bigquery","operation":"insert_rows","table":"orders","rows":[{"value":"source-write"}]}`
					_, err := db.Exec(ctx, `UPDATE data_sources SET read_only=false WHERE organization_id=10 AND slug=$2;
                        UPDATE queries SET data=jsonb_set(data,'{statement}',to_jsonb($3::text)) WHERE id=$1`, pgx.QueryExecModeSimpleProtocol, pipelineID, source, appendRows)
					require.NoError(t, err)
					t.Cleanup(func() {
						_, err := db.Exec(context.WithoutCancel(ctx), `UPDATE data_sources SET read_only=true WHERE organization_id=10 AND slug=$2;
                            UPDATE queries SET data=jsonb_set(data,'{statement}',to_jsonb($3::text)) WHERE id=$1`, pgx.QueryExecModeSimpleProtocol, pipelineID, source, manualRead)
						require.NoError(t, err)
					})
					destinations = nil
				}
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
				for _, destination := range destinations {
					select {
					case err := <-done:
						var timeline string
						require.NoError(t, db.QueryRow(ctx, "SELECT timeline::text FROM pipeline_runs WHERE worker_job_id=$1", jobID).Scan(&timeline))
						t.Fatalf("run stopped before %s dispatch: %v\n%s", destination, err, timeline)
					case <-ctx.Done():
						t.Fatalf("run did not dispatch to %s", destination)
					case id := <-fixture.dispatch:
						require.NoError(t, waitForFixtureExecution(ctx, db, id.String()))
						var bound string
						require.NoError(t, db.QueryRow(ctx, `SELECT ds.slug FROM execution_pipeline_connector_targets target JOIN data_sources ds ON ds.id=target.source_id
                            WHERE target.request_id=$1 AND target.job_id=$2`, id, jobID).Scan(&bound))
						require.Equal(t, destination, bound)
						if destination == sink {
							changeBigQueryAppendAfterHandoff(t, ctx, db, tc.name, sink, config)
						}
						_, err := fixture.isolated.Process(ctx, id)
						require.NoError(t, err)
						if destination == sink && tc.name == "lost-broker-ack" {
							var replyLost bool
							require.NoError(t, db.QueryRow(ctx, `SELECT state='succeeded' AND result_ciphertext IS NULL
                                FROM execution_requests WHERE id=$1`, id).Scan(&replyLost))
							require.True(t, replyLost)
						}
					}
				}
				if tc.runStatus == "canceled" {
					err := <-done
					require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
					if tc.uncertain {
						require.ErrorIs(t, err, writegate.ErrAcknowledgementUncertain)
					}
				} else {
					require.NoError(t, <-done)
				}
				var status, ledger string
				var raw []byte
				require.NoError(t, db.QueryRow(ctx, `SELECT run.status,coalesce(effect.state,'none'),run.timeline
                    FROM pipeline_runs run LEFT JOIN pipeline_sink_effects effect ON (effect.project_environment_id,effect.run_slug)=(run.project_environment_id,run.source_root_run_slug)
                        AND effect.sink_step_slug='publish' WHERE run.worker_job_id=$1`, jobID).Scan(&status, &ledger, &raw))
				require.Equal(t, tc.runStatus, status, string(raw))
				require.Equal(t, tc.ledger, ledger)
				require.NotContains(t, string(raw), "oauth-initial")
				require.NotContains(t, string(raw), "synthetic private diagnostic")
				if entry.replay && tc.uncertain {
					replay.checkUncertainOutcome(t, ctx, run)
				}
				if tc.uncertain || tc.name == "all-rows-rejected" {
					var timeline pipelinerun.RunTimeline
					require.NoError(t, json.Unmarshal(raw, &timeline))
					require.NotNil(t, timeline.Failure)
					require.Equal(t, tc.uncertain, timeline.Failure.OutcomeUncertain)
					if tc.uncertain {
						require.Equal(t, pipelinerun.FailureReasonCodeSinkAcknowledgementUncertain, timeline.Failure.ReasonCode)
						require.True(t, timeline.Failure.AutomaticRetryProhibited)
						retryErr := work()
						switch {
						case entry.replay && tc.runStatus == "canceled":
							require.NoError(t, retryErr, "a rejected replay has no work left")
						case entry.replay || tc.runStatus == "canceled":
							require.ErrorIs(t, retryErr, authorization.ErrQueuedAuthorityLost)
						default:
							require.NoError(t, retryErr)
						}
						if entry.replay {
							replay.checkUncertainOutcome(t, ctx, run)
						}
					}
				}
				if renew {
					require.EqualValues(t, 1, exchanges.Load())
				}
				if tc.name == "sql-job-as-sink" {
					require.EqualValues(t, 1, queries.Load(), "only the source read reaches BigQuery")
					require.Zero(t, exchanges.Load(), "the sink credential is never renewed")
				}
				require.Empty(t, fixture.dispatch)
				require.Equal(t, tc.attempts, attempts.Load())
				require.Equal(t, tc.committed, committed.Load())
			})
		}
	}
}

func changeBigQueryAppendAfterHandoff(t *testing.T, ctx context.Context, db *pgxpool.Pool, phase, sink, config string) {
	t.Helper()
	switch phase {
	case "lost-broker-ack":
		_, err := db.Exec(ctx, `CREATE FUNCTION fixture_forget_bigquery_ack() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN NEW.result_ciphertext := NULL; RETURN NEW; END $$;
            CREATE TRIGGER fixture_forget_bigquery_ack BEFORE UPDATE OF result_ciphertext ON execution_requests
            FOR EACH ROW WHEN (NEW.kind='delegated_pipeline_bigquery' AND NEW.state='succeeded')
            EXECUTE FUNCTION fixture_forget_bigquery_ack();`)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(ctx), `DROP TRIGGER fixture_forget_bigquery_ack ON execution_requests;
                DROP FUNCTION fixture_forget_bigquery_ack();`)
			require.NoError(t, err)
		})
	case "changed-project-after-handoff":
		_, err := db.Exec(ctx, `UPDATE data_sources SET config=jsonb_set(config,'{project_id}','"foreign-project"') WHERE organization_id=10 AND slug=$1`, sink)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(ctx), `UPDATE data_sources SET config=$2 WHERE organization_id=10 AND slug=$1`, sink, config)
			require.NoError(t, err)
		})
	case "narrow-grant-after-handoff":
		const change = `UPDATE credential_oauth_grants SET scopes=array_replace(scopes, $2::text, $3::text)
			WHERE credential_id=(SELECT credential_id FROM data_sources WHERE organization_id=10 AND slug=$1)`
		const full = "https://www.googleapis.com/auth/bigquery"
		_, err := db.Exec(ctx, change, sink, full, full+".readonly")
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(ctx), change, sink, full+".readonly", full)
			require.NoError(t, err)
		})
	case "rotated-credential-after-handoff":
		_, err := db.Exec(ctx, `UPDATE credentials SET updated_at=clock_timestamp() WHERE id=(SELECT credential_id FROM data_sources WHERE organization_id=10 AND slug=$1)`, sink)
		require.NoError(t, err)
	}
}
