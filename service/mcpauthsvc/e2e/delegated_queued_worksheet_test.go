package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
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
	"google.golang.org/api/sheets/v4"

	workspace "github.com/Braidplane/braidplane-core/pkg/connector/googleworkspace"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/executiondelivery"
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

func checkQueuedWorksheet(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, providers credentialssvc.ProviderRegistry,
	schemaJobs producer.DataSourceSchemaImportProducer, pipelines pipelinesvc.Service, webhooks *pipelinewebhooksvc.Service,
	webhookCipher crypto.CredentialCipher, queuedExecutor *queriessvc.ConnectorExecutor,
	request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	const pipelineID = 9771
	const source = "worksheet-sink"
	const path = "/organizations/first/projects/visible/environments/queued-worksheet-sink-qa/pipelines/queued-worksheet-sink-read:execute"
	const read = `{"type":"google_workspace","resource":"spreadsheet","operation":"read","spreadsheet_id":"source-book","worksheet_id":4,"range":"A1:B2"}`
	const sink = `[{"kind":"sink","slug":"publish","sink":{"input":"read","data_source_ref":"remote","operation_type":"google_workspace",
        "input_contract":{"name":"worksheet-rows","representation":"rows","fields":[{"name":"value","type":"string","required":true},{"name":"label","type":"string","required":true}]},
        "idempotency_class":"naturally_idempotent","operation_inline":{"type":"google_workspace","resource":"spreadsheet","operation":"update",
            "spreadsheet_id":"target-book","worksheet_id":0,"range":"A1:B1","columns":["value","label"],"rows":"{{input}}"}}}]`
	fixture := newWorkspaceProviderFixture(t, db, stack, providers, schemaJobs, source)
	previous := *queuedExecutor
	*queuedExecutor = fixture.control
	t.Cleanup(func() {
		*queuedExecutor = previous
		require.NoError(t, fixture.control.Close())
	})
	seedQueuedReadPipeline(t, db, pipelineID, model.DataSourceTypeGoogleWorkspace, source, source, "google_workspace", read)
	replay := newQueuedReadReplayFixture(t, db, webhooks, webhookCipher, pipelineID, source, "google_workspace", read)
	_, err := db.Exec(t.Context(), `
UPDATE data_sources SET read_only=false WHERE organization_id=10 AND slug=$2;
UPDATE data_source_refs SET required_capabilities=ARRAY['pipeline_source','pipeline_sink'] WHERE id=$1;
UPDATE pipeline_specs SET spec_jsonb=jsonb_set(spec_jsonb,'{steps}',spec_jsonb->'steps' || $3::jsonb) WHERE id=$1;
UPDATE pipeline_versions SET spec_jsonb=jsonb_set(spec_jsonb,'{steps}',spec_jsonb->'steps' || $3::jsonb) WHERE id IN ($1,$1::bigint+100)`,
		pgx.QueryExecModeSimpleProtocol, pipelineID, source, sink)
	require.NoError(t, err)
	logger := slog.New(slog.DiscardHandler)
	worker := consumer.NewPipelineRunExecutionWorker(pipelines, logger)
	for _, entry := range []struct {
		name   string
		replay bool
	}{{"manual", false}, {"replay", true}} {
		for _, tc := range []struct {
			name, status              string
			metadata, writes, applied int32
			uncertain                 bool
		}{
			{"confirmed", "succeeded", 1, 1, 2, false},
			{"title-reassigned", "succeeded", 1, 1, 2, false},
			{"source-title-reassigned", "succeeded", 1, 1, 2, false},
			{"foreign-source-grid", "failed", 0, 0, 0, false},
			{"revoked-in-source-response", "canceled", 0, 0, 0, false},
			{"rejected", "failed", 1, 1, 0, false},
			{"partial-ack", "failed", 1, 1, 1, true},
			{"foreign-ack", "failed", 1, 1, 2, true},
			{"lost-ack", "failed", 1, 1, 2, true},
			{"revoked-after-metadata", "canceled", 1, 0, 0, false},
			{"revoked-after-write", "canceled", 1, 1, 2, false},
			{"changed-config-after-handoff", "canceled", 0, 0, 0, false},
			{"credential-rotated-after-handoff", "canceled", 0, 0, 0, false},
			{"source-write-denied", "canceled", 0, 0, 0, false},
			{"renewed", "succeeded", 1, 1, 2, false},
			{"revoked-during-renewal", "canceled", 0, 0, 0, false},
		} {
			t.Run(entry.name+"-"+tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()
				token := issueToken(t, entry.replay)
				revoke := func() error {
					_, err := db.Exec(ctx, "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(token))
					return err
				}
				var metadata, writes, applied, foreignWrites, exchanges, identities atomic.Int32
				var sourceFile, sourceGrid, sourceValues atomic.Int32
				var titleReassigned atomic.Bool
				renew := tc.name == "renewed" || tc.name == "revoked-during-renewal"
				if renew || tc.name == "source-write-denied" {
					_, err := db.Exec(ctx, `UPDATE credential_oauth_grants SET access_token_expires_at=clock_timestamp()-interval '1 minute'
                        WHERE credential_id=(SELECT credential_id FROM data_sources WHERE organization_id=10 AND slug=$1)`, source)
					require.NoError(t, err)
					t.Cleanup(func() {
						_, err := db.Exec(context.WithoutCancel(ctx), `UPDATE credential_oauth_grants SET access_token_expires_at=clock_timestamp()+interval '1 hour'
                            WHERE credential_id=(SELECT credential_id FROM data_sources WHERE organization_id=10 AND slug=$1)`, source)
						require.NoError(t, err)
					})
				}
				if tc.name == "source-write-denied" {
					const invalidRead = `{"type":"google_workspace","resource":"spreadsheet","operation":"update","spreadsheet_id":"target-book","worksheet_id":0,"range":"A1:B1","columns":["value","label"],"rows":[{"value":"wrong stage","label":"synthetic"}]}`
					const replaceStatement = `UPDATE queries SET data=jsonb_set(data,'{statement}',to_jsonb($2::text)) WHERE id IN ($1,$1::bigint+100)`
					_, err := db.Exec(ctx, replaceStatement, pipelineID, invalidRead)
					require.NoError(t, err)
					t.Cleanup(func() {
						_, err := db.Exec(context.WithoutCancel(ctx), replaceStatement, pipelineID, read)
						require.NoError(t, err)
					})
				}
				handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/token" {
						exchanges.Add(1)
						assert.True(t, renew)
						assert.Equal(t, "workspace-refresh", r.Form.Get("refresh_token"))
						if tc.name == "revoked-during-renewal" {
							assert.NoError(t, revoke())
						}
						_, _ = fmt.Fprintf(w, `{"access_token":"worksheet-renewed","expires_in":3600,"token_type":"Bearer","scope":%q}`, "openid email "+workspace.FileScope)
						return
					}
					if r.URL.Path == "/v1/userinfo" {
						identities.Add(1)
						assert.Equal(t, "Bearer worksheet-renewed", r.Header.Get("Authorization"))
						_, _ = fmt.Fprint(w, `{"sub":"workspace-account","email":"fixture@example.test","email_verified":true}`)
						return
					}
					if tc.name == "renewed" {
						assert.Equal(t, "Bearer worksheet-renewed", r.Header.Get("Authorization"))
					}
					switch r.URL.Path {
					case "/drive/v3/files/source-book":
						sourceFile.Add(1)
						_, _ = fmt.Fprint(w, `{"id":"source-book","mimeType":"application/vnd.google-apps.spreadsheet"}`)
					case "/drive/v3/files/target-book":
						_, _ = fmt.Fprint(w, `{"id":"target-book","mimeType":"application/vnd.google-apps.spreadsheet","capabilities":{"canEdit":true}}`)
					case "/v4/spreadsheets/source-book":
						sourceGrid.Add(1)
						_, _ = fmt.Fprint(w, `{"spreadsheetId":"source-book","sheets":[{"properties":{"sheetId":4,"title":"Source","gridProperties":{"rowCount":20,"columnCount":10}}}]}`)
					case "/v4/spreadsheets/source-book/values:batchGetByDataFilter":
						sourceValues.Add(1)
						assertWorksheetValuesFilter(t, r, 4, 2, 2)
						if !entry.replay && tc.name == "confirmed" {
							// Cover a successful provider response arriving just beyond the old fixture deadline.
							time.Sleep(1100 * time.Millisecond)
						}
						body := `{"spreadsheetId":"source-book","valueRanges":[{"dataFilters":[{"gridRange":{"sheetId":4,"startRowIndex":0,"endRowIndex":2,"startColumnIndex":0,"endColumnIndex":2}}],"valueRange":{"range":"'Source'!A1:B2","values":[["value","label"],["synthetic","safe"]]}}]}`
						switch tc.name {
						case "source-title-reassigned":
							body = strings.Replace(body, "'Source'!", "'Renamed Source'!", 1)
						case "foreign-source-grid":
							body = strings.Replace(body, `"sheetId":4`, `"sheetId":8`, 1)
						case "revoked-in-source-response":
							assert.NoError(t, revoke())
						}
						_, _ = fmt.Fprint(w, body)
					case "/v4/spreadsheets/target-book":
						metadata.Add(1)
						titleReassigned.Store(tc.name == "title-reassigned")
						if tc.name == "revoked-after-metadata" {
							assert.NoError(t, revoke())
						}
						_, _ = fmt.Fprint(w, `{"spreadsheetId":"target-book","sheets":[{"properties":{"sheetId":0,"title":"Target","gridProperties":{"rowCount":20,"columnCount":10}}}]}`)
					case "/v4/spreadsheets/target-book/values/'Target'!A1:B1", "/v4/spreadsheets/target-book/values:batchUpdateByDataFilter":
						writes.Add(1)
						assert.Equal(t, "sheets.googleapis.com", r.Host)
						usesTitle := strings.Contains(r.URL.Path, "/values/")
						if usesTitle {
							assert.Equal(t, http.MethodPut, r.Method)
						} else {
							assert.Equal(t, http.MethodPost, r.Method)
							var write sheets.BatchUpdateValuesByDataFilterRequest
							var raw json.RawMessage
							if !assert.NoError(t, json.NewDecoder(r.Body).Decode(&raw)) || !assert.NoError(t, json.Unmarshal(raw, &write)) {
								http.Error(w, "invalid", http.StatusBadRequest)
								return
							}
							assert.Contains(t, string(raw), `"sheetId":0`)
							assert.Contains(t, string(raw), `"startRowIndex":0`)
							assert.Contains(t, string(raw), `"startColumnIndex":0`)
							assert.Equal(t, "RAW", write.ValueInputOption)
							if assert.Len(t, write.Data, 1) && assert.NotNil(t, write.Data[0].DataFilter) && assert.NotNil(t, write.Data[0].DataFilter.GridRange) {
								assert.Equal(t, &sheets.GridRange{SheetId: 0, EndRowIndex: 1, EndColumnIndex: 2}, write.Data[0].DataFilter.GridRange)
								assert.Equal(t, [][]any{{"synthetic", "safe"}}, write.Data[0].Values)
							}
						}
						if tc.name == "rejected" {
							w.WriteHeader(http.StatusForbidden)
							_, _ = fmt.Fprint(w, `{"error":{"code":403,"message":"synthetic private diagnostic"}}`)
							return
						}
						switch {
						case usesTitle && titleReassigned.Load():
							foreignWrites.Add(1)
						case tc.name == "partial-ack":
							applied.Add(1)
						default:
							applied.Add(2)
						}
						if tc.name == "revoked-after-write" {
							assert.NoError(t, revoke())
						}
						if tc.name == "lost-ack" {
							w.Header().Set("Content-Length", "2000")
							_, _ = fmt.Fprint(w, `{"spreadsheetId":`)
							return
						}
						const ack = `{"spreadsheetId":"target-book","totalUpdatedSheets":1,"totalUpdatedRows":1,"totalUpdatedColumns":2,"totalUpdatedCells":2,
                            "responses":[{"dataFilter":{"gridRange":{"sheetId":0,"startRowIndex":0,"endRowIndex":1,"startColumnIndex":0,"endColumnIndex":2}},"updatedRows":1,"updatedColumns":2,"updatedCells":2}]}`
						switch tc.name {
						case "partial-ack":
							_, _ = fmt.Fprint(w, strings.Replace(ack, `"totalUpdatedCells":2`, `"totalUpdatedCells":1`, 1))
						case "foreign-ack":
							_, _ = fmt.Fprint(w, strings.Replace(ack, `"sheetId":0`, `"sheetId":9`, 1))
						default:
							_, _ = fmt.Fprint(w, ack)
						}
					default:
						t.Errorf("unexpected Workspace path %s %s", r.Method, r.URL.Path)
						http.NotFound(w, r)
					}
				})
				fixture.provider.Store(&handler)
				defer fixture.provider.Store(nil)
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
				handoffs := 2
				switch tc.name {
				case "revoked-during-renewal", "source-write-denied":
					handoffs = 0
				case "foreign-source-grid", "revoked-in-source-response":
					handoffs = 1
				}
				for stage := range handoffs {
					select {
					case err := <-done:
						var timeline, deliveries string
						require.NoError(t, db.QueryRow(ctx, `SELECT timeline::text, COALESCE((
							SELECT jsonb_agg(jsonb_build_object('state', request.state,
								'queue_ms', round(EXTRACT(EPOCH FROM (request.started_at-request.created_at))*1000),
								'run_ms', round(EXTRACT(EPOCH FROM (request.completed_at-request.started_at))*1000))
								ORDER BY request.created_at)
							FROM execution_pipeline_connector_targets target JOIN execution_requests request ON request.id=target.request_id
							WHERE target.job_id=$1
						), '[]'::jsonb)::text FROM pipeline_runs WHERE worker_job_id=$1`, jobID).Scan(&timeline, &deliveries))
						code := workspaceFixtureFailureCode(ctx, t, db, fixture.cipher, jobID)
						t.Fatalf("run stopped before handoff %d: %v\nDelivery state: %s\nBroker error code: %q\nSource calls: file=%d grid=%d values=%d\n%s",
							stage+1, err, deliveries, code, sourceFile.Load(), sourceGrid.Load(), sourceValues.Load(), timeline)
					case <-ctx.Done():
						t.Fatalf("run did not dispatch to stage %d", stage+1)
					case id := <-fixture.dispatch:
						require.NoError(t, waitForFixtureExecution(ctx, db, id.String()))
						var bound string
						require.NoError(t, db.QueryRow(ctx, `SELECT ds.slug FROM execution_pipeline_connector_targets target JOIN data_sources ds ON ds.id=target.source_id
                            WHERE target.request_id=$1 AND target.job_id=$2`, id, jobID).Scan(&bound))
						require.Equal(t, source, bound)
						if stage == 1 {
							switch tc.name {
							case "changed-config-after-handoff":
								_, err := db.Exec(ctx, "UPDATE data_sources SET config='{}' WHERE organization_id=10 AND slug=$1", source)
								require.NoError(t, err)
								t.Cleanup(func() {
									_, err := db.Exec(context.WithoutCancel(ctx), `UPDATE data_sources SET config='{"access_mode":"selected_files"}' WHERE organization_id=10 AND slug=$1`, source)
									require.NoError(t, err)
								})
							case "credential-rotated-after-handoff":
								_, err := db.Exec(ctx, `UPDATE credentials SET updated_at=clock_timestamp() WHERE id=(SELECT credential_id FROM data_sources WHERE organization_id=10 AND slug=$1)`, source)
								require.NoError(t, err)
							}
						}
						for {
							delivery, err := fixture.isolated.Process(ctx, id)
							require.NoError(t, err)
							if delivery.Disposition != executiondelivery.ProcessRetryAt {
								require.Equal(t, executiondelivery.ProcessDone, delivery.Disposition)
								break
							}
							timer := time.NewTimer(max(time.Until(delivery.RetryAt), 0))
							select {
							case <-timer.C:
							case <-ctx.Done():
								timer.Stop()
								t.Fatalf("fixture delivery did not finish at handoff %d: %v", stage+1, ctx.Err())
							}
						}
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
				if handoffs < 2 {
					wantLedger = ""
				}
				require.Equal(t, wantLedger, ledger)
				require.Zero(t, foreignWrites.Load())
				require.NotContains(t, string(raw), "synthetic private diagnostic")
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
				if renew {
					require.EqualValues(t, 1, exchanges.Load())
					if tc.name == "renewed" {
						require.EqualValues(t, 1, identities.Load())
					}
				} else {
					require.Zero(t, exchanges.Load())
				}
				require.Equal(t, tc.metadata, metadata.Load())
				require.Equal(t, tc.writes, writes.Load())
				require.Equal(t, tc.applied, applied.Load())
				require.Empty(t, fixture.dispatch)
			})
		}
	}
}

func workspaceFixtureFailureCode(ctx context.Context, t *testing.T, db *pgxpool.Pool, cipher crypto.AES256, jobID int64) string {
	t.Helper()
	var ciphertext []byte
	err := db.QueryRow(ctx, `SELECT request.result_ciphertext
FROM execution_pipeline_connector_targets target JOIN execution_requests request ON request.id=target.request_id
WHERE target.job_id=$1 AND request.state='failed' AND request.result_ciphertext IS NOT NULL
ORDER BY request.created_at DESC LIMIT 1`, jobID).Scan(&ciphertext)
	if err != nil {
		return ""
	}
	plaintext, err := cipher.Decrypt(ciphertext)
	if err != nil {
		return ""
	}
	defer clear(plaintext)
	var response struct {
		Code string `json:"error_code"`
	}
	if json.Unmarshal(plaintext, &response) != nil {
		return ""
	}
	return response.Code
}
