package e2e

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"mime/multipart"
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
	"google.golang.org/api/drive/v3"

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

func checkQueuedDriveBuffered(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, providers credentialssvc.ProviderRegistry,
	schemaJobs producer.DataSourceSchemaImportProducer, pipelines pipelinesvc.Service, webhooks *pipelinewebhooksvc.Service,
	webhookCipher crypto.CredentialCipher, queuedExecutor *queriessvc.ConnectorExecutor,
	request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	const pipelineID = 9781
	const source = "drive-buffered-sink"
	const path = "/organizations/first/projects/visible/environments/queued-drive-buffered-sink-qa/pipelines/queued-drive-buffered-sink-read:execute"
	const read = `{"type":"google_workspace","resource":"file","operation":"read","file_id":"input-file","format":"json"}`
	const sink = `[{"kind":"sink","slug":"publish","sink":{"input":"read","data_source_ref":"remote","operation_type":"google_workspace",
        "input_contract":{"name":"drive-rows","representation":"rows","fields":[{"name":"value","type":"string","required":true}]},
        "idempotency_class":%q,"operation_inline":{"type":"google_workspace","resource":"file",%s,"format":"json","content":"{{input}}"}}}]`
	const fileBody = `[{"value":"synthetic"}]`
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
UPDATE data_source_refs SET required_capabilities=ARRAY['pipeline_source','pipeline_sink'] WHERE id=$1`,
		pgx.QueryExecModeSimpleProtocol, pipelineID, source)
	require.NoError(t, err)
	worker := consumer.NewPipelineRunExecutionWorker(pipelines, slog.New(slog.DiscardHandler))
	for _, viaReplay := range []bool{false, true} {
		for _, tc := range []struct {
			name, status        string
			create, uncertain   bool
			dispatched, applied int32
		}{
			{"create-in-resolved-root", "succeeded", true, false, 1, 1},
			{"update-exact-file", "succeeded", false, false, 1, 1},
			{"folder-unverified", "failed", true, false, 0, 0},
			{"provider-denied", "failed", false, false, 1, 0},
			{"foreign-parent", "failed", true, true, 1, 1},
			{"foreign-file", "failed", false, true, 1, 1},
			{"checksum-mismatch", "failed", false, true, 1, 1},
			{"short-ack", "failed", false, true, 1, 1},
			{"lost-ack", "failed", false, true, 1, 1},
			{"revoked-after-metadata", "canceled", true, false, 0, 0},
			{"revoked-after-upload", "canceled", false, false, 1, 1},
		} {
			mode := "manual"
			if viaReplay {
				mode = "replay"
			}
			t.Run(mode+"-"+tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()
				token := issueToken(t, viaReplay)
				revoke := func() error {
					_, err := db.Exec(ctx, "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(token))
					return err
				}
				policy, operation := "naturally_idempotent", `"operation":"update","file_id":"target-file"`
				if tc.create {
					policy, operation = "unsafe", `"operation":"create","folder_id":"root","name":"report.json"`
				}
				_, err := db.Exec(ctx, `
UPDATE pipeline_specs SET spec_jsonb=jsonb_set(spec_jsonb,'{steps}',jsonb_build_array(spec_jsonb->'steps'->0) || $2::jsonb) WHERE id=$1;
UPDATE pipeline_versions SET spec_jsonb=jsonb_set(spec_jsonb,'{steps}',jsonb_build_array(spec_jsonb->'steps'->0) || $2::jsonb) WHERE id=$1;
UPDATE pipeline_versions SET spec_jsonb=jsonb_set(spec_jsonb,'{steps}',jsonb_build_array(spec_jsonb->'steps'->0,spec_jsonb->'steps'->1,spec_jsonb->'steps'->2) || $2::jsonb) WHERE id=$1::bigint+100`,
					pgx.QueryExecModeSimpleProtocol, pipelineID, fmt.Sprintf(sink, policy, operation))
				require.NoError(t, err)
				var uploads, applied atomic.Int32
				handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					assert.Equal(t, "Bearer workspace-initial", r.Header.Get("Authorization"))
					switch r.URL.Path {
					case "/drive/v3/files/input-file":
						if r.URL.Query().Get("alt") == "media" {
							_, _ = io.WriteString(w, fileBody)
						} else {
							_, _ = io.WriteString(w, `{"id":"input-file","name":"input.json","mimeType":"application/json","capabilities":{"canDownload":true}}`)
						}
					case "/drive/v3/files/root":
						assert.True(t, tc.create)
						id := "resolved-root"
						if tc.name == "folder-unverified" {
							id = "root"
						}
						if tc.name == "revoked-after-metadata" {
							assert.NoError(t, revoke())
						}
						_, _ = fmt.Fprintf(w, `{"id":%q,"mimeType":"application/vnd.google-apps.folder","capabilities":{"canAddChildren":true}}`, id)
					case "/drive/v3/files/target-file":
						assert.False(t, tc.create)
						_, _ = io.WriteString(w, `{"id":"target-file","name":"report.json","mimeType":"application/json","capabilities":{"canEdit":true}}`)
					case "/upload/drive/v3/files", "/upload/drive/v3/files/target-file":
						uploads.Add(1)
						reply := drive.File{Id: "target-file", Name: "report.json", MimeType: "application/json", Size: int64(len(fileBody))}
						assert.Equal(t, "multipart", r.URL.Query().Get("uploadType"))
						assert.Equal(t, "true", r.URL.Query().Get("supportsAllDrives"))
						assert.Contains(t, r.URL.Query().Get("fields"), "parents,size,sha256Checksum")
						metadata, body, err := readDriveMultipart(r)
						if !assert.NoError(t, err) {
							w.WriteHeader(http.StatusBadRequest)
							return
						}
						assert.JSONEq(t, fileBody, string(body))
						if tc.create {
							assert.Equal(t, "/upload/drive/v3/files", r.URL.Path)
							assert.Equal(t, http.MethodPost, r.Method)
							assert.Equal(t, "report.json", metadata.Name)
							assert.Equal(t, []string{"resolved-root"}, metadata.Parents)
							reply.Id, reply.Parents = "new-file", []string{"resolved-root"}
						} else {
							assert.Equal(t, "/upload/drive/v3/files/target-file", r.URL.Path)
							assert.Equal(t, http.MethodPatch, r.Method)
							assert.Empty(t, metadata.Parents)
							assert.Empty(t, metadata.Name)
						}
						if tc.name == "provider-denied" {
							w.WriteHeader(http.StatusForbidden)
							_, _ = io.WriteString(w, `{"error":{"code":403,"message":"synthetic private diagnostic"}}`)
							return
						}
						applied.Add(1)
						digest := sha256.Sum256(body)
						reply.Sha256Checksum = hex.EncodeToString(digest[:])
						switch tc.name {
						case "foreign-parent":
							reply.Parents = []string{"another-folder"}
						case "foreign-file":
							reply.Id = "another-file"
						case "checksum-mismatch":
							reply.Sha256Checksum = strings.Repeat("0", 64)
						case "short-ack":
							reply.Size--
						case "lost-ack":
							w.Header().Set("Content-Length", "2000")
							_, _ = io.WriteString(w, `{"id":`)
							return
						case "revoked-after-upload":
							assert.NoError(t, revoke())
						}
						assert.NoError(t, json.NewEncoder(w).Encode(&reply))
					default:
						t.Errorf("unexpected Drive request %s %s", r.Method, r.URL.Path)
						http.NotFound(w, r)
					}
				})
				fixture.provider.Store(&handler)
				defer fixture.provider.Store(nil)
				run := mode + "-" + tc.name
				var jobID int64
				var work func() error
				if viaReplay {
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
				for stage := range 2 {
					select {
					case err := <-done:
						var timeline string
						require.NoError(t, db.QueryRow(ctx, "SELECT timeline::text FROM pipeline_runs WHERE worker_job_id=$1", jobID).Scan(&timeline))
						t.Fatalf("run stopped before handoff %d: %v\n%s", stage+1, err, timeline)
					case <-ctx.Done():
						t.Fatalf("run did not dispatch to stage %d", stage+1)
					case id := <-fixture.dispatch:
						require.NoError(t, waitForFixtureExecution(ctx, db, id.String()))
						_, err := fixture.isolated.Process(ctx, id)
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
				require.NoError(t, db.QueryRow(ctx, `SELECT run.status,effect.state,run.timeline
                    FROM pipeline_runs run JOIN pipeline_sink_effects effect ON (effect.project_environment_id,effect.run_slug)=(run.project_environment_id,run.source_root_run_slug)
                    WHERE run.worker_job_id=$1 AND effect.sink_step_slug='publish'`, jobID).Scan(&status, &ledger, &raw))
				require.Equal(t, tc.status, status, string(raw))
				wantLedger := "in_progress"
				if status == "succeeded" {
					wantLedger = "succeeded"
				}
				require.Equal(t, wantLedger, ledger)
				require.NotContains(t, string(raw), "synthetic private diagnostic")
				if status == "failed" {
					var timeline pipelinerun.RunTimeline
					require.NoError(t, json.Unmarshal(raw, &timeline))
					require.NotNil(t, timeline.Failure)
					require.Equal(t, tc.uncertain, timeline.Failure.OutcomeUncertain)
					if tc.uncertain {
						require.Equal(t, pipelinerun.FailureReasonCodeSinkAcknowledgementUncertain, timeline.Failure.ReasonCode)
						require.True(t, timeline.Failure.AutomaticRetryProhibited)
						if viaReplay {
							replay.checkUncertainOutcome(t, ctx, run)
							require.ErrorIs(t, work(), authorization.ErrQueuedAuthorityLost)
							replay.checkUncertainOutcome(t, ctx, run)
						} else {
							require.NoError(t, work())
						}
					}
				}
				require.Equal(t, tc.dispatched, uploads.Load())
				require.Equal(t, tc.applied, applied.Load())
				require.Empty(t, fixture.dispatch)
			})
		}
	}
}

func readDriveMultipart(r *http.Request) (drive.File, []byte, error) {
	var metadata drive.File
	_, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil {
		return metadata, nil, err
	}
	reader := multipart.NewReader(r.Body, params["boundary"])
	first, err := reader.NextPart()
	if err != nil {
		return metadata, nil, err
	}
	if err := json.NewDecoder(first).Decode(&metadata); err != nil {
		return metadata, nil, err
	}
	second, err := reader.NextPart()
	if err != nil {
		return metadata, nil, err
	}
	body, err := io.ReadAll(second)
	return metadata, body, err
}
