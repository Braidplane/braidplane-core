package e2e

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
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
	"google.golang.org/api/drive/v3"

	"github.com/Braidplane/braidplane-core/pkg/connector/filestream"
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

func checkQueuedDriveStream(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, providers credentialssvc.ProviderRegistry,
	schemaJobs producer.DataSourceSchemaImportProducer, pipelines pipelinesvc.Service, webhooks *pipelinewebhooksvc.Service,
	webhookCipher crypto.CredentialCipher, queuedExecutor *queriessvc.ConnectorExecutor,
	request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	const pipelineID = 9791
	const source = "drive-stream-sink"
	const path = "/organizations/first/projects/visible/environments/queued-drive-stream-sink-qa/pipelines/queued-drive-stream-sink-read:execute"
	const read = `{"type":"google_workspace","resource":"file","operation":"read","file_id":"input-file","format":"file"}`
	const contract = `{"name":"retained-file","representation":"file"}`
	const sink = `[{"kind":"sink","slug":"publish","sink":{"input":"read","data_source_ref":"remote","operation_type":"google_workspace",
        "input_contract":%s,"idempotency_class":%q,"operation_inline":{"type":"google_workspace","resource":"file",%s,"format":"file","content":"{{input}}"}}}]`
	payload := append(bytes.Repeat([]byte("d"), filestream.ChunkBytes), []byte("final drive chunk")...)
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
UPDATE pipeline_specs SET spec_jsonb=jsonb_set(spec_jsonb,'{steps,0,query,output_contract}',$3::jsonb) WHERE id=$1;
UPDATE pipeline_versions SET spec_jsonb=jsonb_set(spec_jsonb,'{steps,0,query,output_contract}',$3::jsonb) WHERE id=$1;
UPDATE pipeline_versions SET spec_jsonb=jsonb_set(spec_jsonb,'{steps,2,query,output_contract}',$3::jsonb) WHERE id=$1::bigint+100`,
		pgx.QueryExecModeSimpleProtocol, pipelineID, source, contract)
	require.NoError(t, err)
	worker := consumer.NewPipelineRunExecutionWorker(pipelines, slog.New(slog.DiscardHandler))
	for _, viaReplay := range []bool{false, true} {
		for _, tc := range []struct {
			name, status      string
			create, uncertain bool
			sessions, chunks  int32
			committed         bool
		}{
			{"create-in-resolved-root", "succeeded", true, false, 1, 2, true},
			{"update-exact-file", "succeeded", false, false, 1, 2, true},
			{"foreign-session-host", "failed", false, true, 1, 0, false},
			{"foreign-session-file", "failed", false, true, 1, 0, false},
			{"revoked-after-session", "canceled", true, false, 1, 0, false},
			{"revoked-between-chunks", "canceled", false, false, 1, 1, false},
			{"revoked-after-commit", "canceled", false, false, 1, 2, true},
			{"partial-range", "failed", false, true, 1, 1, false},
			{"changed-session", "failed", false, true, 1, 1, false},
			{"lost-final-reply", "failed", true, true, 1, 2, true},
			{"foreign-parent", "failed", true, true, 1, 2, true},
			{"source-incomplete", "failed", false, false, 0, 0, false},
			{"source-revoked", "canceled", false, false, 0, 0, false},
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
					policy, operation = "unsafe", `"operation":"create","folder_id":"root","name":"report.bin"`
				}
				_, err := db.Exec(ctx, `
UPDATE pipeline_specs SET spec_jsonb=jsonb_set(spec_jsonb,'{steps}',jsonb_build_array(spec_jsonb->'steps'->0) || $2::jsonb) WHERE id=$1;
UPDATE pipeline_versions SET spec_jsonb=jsonb_set(spec_jsonb,'{steps}',jsonb_build_array(spec_jsonb->'steps'->0) || $2::jsonb) WHERE id=$1;
UPDATE pipeline_versions SET spec_jsonb=jsonb_set(spec_jsonb,'{steps}',jsonb_build_array(spec_jsonb->'steps'->0,spec_jsonb->'steps'->1,spec_jsonb->'steps'->2) || $2::jsonb) WHERE id=$1::bigint+100`,
					pgx.QueryExecModeSimpleProtocol, pipelineID, fmt.Sprintf(sink, contract, policy, operation))
				require.NoError(t, err)
				provider := &driveStreamProvider{scenario: tc.name, create: tc.create, payload: payload, revoke: revoke}
				handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { provider.serve(t, w, r) })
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
				handoffs := 2
				if strings.HasPrefix(tc.name, "source-") {
					handoffs = 1
				}
				done := make(chan error, 1)
				go func() { done <- work() }()
				var sourceRequest string
				for stage := range handoffs {
					select {
					case err := <-done:
						var timeline string
						require.NoError(t, db.QueryRow(ctx, "SELECT timeline::text FROM pipeline_runs WHERE worker_job_id=$1", jobID).Scan(&timeline))
						t.Fatalf("run stopped before handoff %d: %v\n%s", stage+1, err, timeline)
					case <-ctx.Done():
						t.Fatalf("run did not dispatch to stage %d", stage+1)
					case id := <-fixture.dispatch:
						require.NoError(t, waitForFixtureExecution(ctx, db, id.String()))
						if stage == 0 {
							sourceRequest = id.String()
						}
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
				require.NoError(t, db.QueryRow(ctx, `SELECT run.status,coalesce(effect.state,''),run.timeline
                    FROM pipeline_runs run LEFT JOIN pipeline_sink_effects effect ON (effect.project_environment_id,effect.run_slug)=(run.project_environment_id,run.source_root_run_slug)
                        AND effect.sink_step_slug='publish' WHERE run.worker_job_id=$1`, jobID).Scan(&status, &ledger, &raw))
				require.Equal(t, tc.status, status, string(raw))
				wantLedger, wantRetained := "in_progress", 1
				if status == "succeeded" {
					wantLedger = "succeeded"
				}
				if handoffs == 1 {
					wantLedger, wantRetained = "", 0
				}
				require.Equal(t, wantLedger, ledger)
				require.NotContains(t, string(raw), "upload_id")
				var retained, sealed int
				require.NoError(t, db.QueryRow(ctx, "SELECT count(*), count(*) FILTER (WHERE sealed) FROM retained_file_streams WHERE request_id=$1", sourceRequest).Scan(&retained, &sealed))
				require.Equal(t, wantRetained, retained)
				require.Equal(t, retained, sealed)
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
				require.Equal(t, tc.sessions, provider.sessions.Load())
				require.Equal(t, tc.chunks, provider.chunks.Load())
				require.Equal(t, tc.committed, provider.committed.Load())
				require.Empty(t, fixture.dispatch)
			})
		}
	}
}

type driveStreamProvider struct {
	scenario         string
	create           bool
	payload          []byte
	revoke           func() error
	sessions, chunks atomic.Int32
	committed        atomic.Bool
}

func (f *driveStreamProvider) serve(t *testing.T, w http.ResponseWriter, r *http.Request) {
	t.Helper()
	assert.Equal(t, "Bearer workspace-initial", r.Header.Get("Authorization"))
	const uploads = "/upload/drive/v3/files"
	uploadPath := uploads + "/target-file"
	if f.create {
		uploadPath = uploads
	}
	switch r.URL.Path {
	case "/drive/v3/files/input-file":
		if r.URL.Query().Get("alt") != "media" {
			_, _ = io.WriteString(w, `{"id":"input-file","name":"input.bin","mimeType":"application/octet-stream","capabilities":{"canDownload":true}}`)
			return
		}
		w.Header().Set("Content-Length", fmt.Sprint(len(f.payload)))
		if f.scenario == "source-revoked" {
			if err := f.revoke(); err != nil {
				t.Errorf("expire the fixture grant: %v", err)
				return
			}
		}
		if f.scenario == "source-incomplete" {
			_, _ = w.Write(f.payload[:64])
			return
		}
		_, _ = w.Write(f.payload)
	case "/drive/v3/files/root":
		assert.True(t, f.create)
		_, _ = io.WriteString(w, `{"id":"resolved-root","mimeType":"application/vnd.google-apps.folder","capabilities":{"canAddChildren":true}}`)
	case "/drive/v3/files/target-file":
		assert.False(t, f.create)
		_, _ = io.WriteString(w, `{"id":"target-file","name":"report.bin","mimeType":"application/octet-stream","capabilities":{"canEdit":true}}`)
	case uploadPath:
		assert.Equal(t, "www.googleapis.com", r.Host)
		if r.Method == http.MethodPut {
			f.chunk(t, w, r)
			return
		}
		f.sessions.Add(1)
		assert.Equal(t, "resumable", r.URL.Query().Get("uploadType"))
		assert.Equal(t, fmt.Sprint(len(f.payload)), r.Header.Get("X-Upload-Content-Length"))
		assert.Equal(t, "application/octet-stream", r.Header.Get("X-Upload-Content-Type"))
		var metadata drive.File
		if err := json.NewDecoder(r.Body).Decode(&metadata); err != nil {
			t.Errorf("decode resumable upload metadata: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if f.create {
			assert.Equal(t, http.MethodPost, r.Method)
			assert.Equal(t, []string{"resolved-root"}, metadata.Parents)
		} else {
			assert.Equal(t, http.MethodPatch, r.Method)
			assert.Empty(t, metadata.Parents)
		}
		location := "https://www.googleapis.com" + uploadPath + "?uploadType=resumable&upload_id=synthetic"
		switch f.scenario {
		case "foreign-session-host":
			location = strings.Replace(location, "www.googleapis.com", "foreign.example.test", 1)
		case "foreign-session-file":
			location = strings.Replace(location, "target-file", "other-file", 1)
		case "revoked-after-session":
			if err := f.revoke(); err != nil {
				t.Errorf("expire the fixture grant: %v", err)
				return
			}
		}
		w.Header().Set("Location", location)
	default:
		t.Errorf("unexpected Drive request %s %s", r.Method, r.URL.Path)
		http.NotFound(w, r)
	}
}

func (f *driveStreamProvider) chunk(t *testing.T, w http.ResponseWriter, r *http.Request) {
	t.Helper()
	number := f.chunks.Add(1)
	assert.Equal(t, "synthetic", r.URL.Query().Get("upload_id"))
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		t.Errorf("receive Drive upload chunk: %v", err)
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	total := len(f.payload)
	if number == 1 {
		const end = filestream.ChunkBytes
		assert.Equal(t, fmt.Sprintf("bytes 0-%d/%d", end-1, total), r.Header.Get("Content-Range"))
		assert.True(t, bytes.Equal(f.payload[:end], raw))
		ack := fmt.Sprintf("bytes=0-%d", end-1)
		switch f.scenario {
		case "partial-range":
			ack = "bytes=0-8"
		case "changed-session":
			w.Header().Set("Location", "https://www.googleapis.com/upload/drive/v3/files/target-file?upload_id=another")
		case "revoked-between-chunks":
			if err := f.revoke(); err != nil {
				t.Errorf("expire the fixture grant: %v", err)
				return
			}
		}
		w.Header().Set("Range", ack)
		w.WriteHeader(http.StatusPermanentRedirect)
		return
	}
	assert.EqualValues(t, 2, number)
	assert.Equal(t, fmt.Sprintf("bytes %d-%d/%d", filestream.ChunkBytes, total-1, total), r.Header.Get("Content-Range"))
	assert.True(t, bytes.Equal(f.payload[filestream.ChunkBytes:], raw))
	f.committed.Store(true)
	if f.scenario == "lost-final-reply" {
		w.Header().Set("Content-Length", "2000")
		_, _ = io.WriteString(w, `{"id":`)
		return
	}
	if f.scenario == "revoked-after-commit" {
		if err := f.revoke(); err != nil {
			t.Errorf("expire the fixture grant: %v", err)
			return
		}
	}
	digest := sha256.Sum256(f.payload)
	result := drive.File{Id: "target-file", Name: "report.bin", MimeType: "application/octet-stream", Size: int64(total), Sha256Checksum: hex.EncodeToString(digest[:])}
	if f.create {
		result.Id, result.Parents = "new-file", []string{"resolved-root"}
	}
	if f.scenario == "foreign-parent" {
		result.Parents = []string{"another-folder"}
	}
	if err := json.NewEncoder(w).Encode(&result); err != nil {
		t.Errorf("send Drive upload acknowledgement: %v", err)
	}
}
