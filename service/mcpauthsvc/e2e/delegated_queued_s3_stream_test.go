package e2e

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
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
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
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

func checkQueuedS3Stream(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, pipelines pipelinesvc.Service, webhooks *pipelinewebhooksvc.Service,
	webhookCipher crypto.CredentialCipher, queuedExecutor *queriessvc.ConnectorExecutor,
	request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	const pipelineID = 9811
	const source = "s3-stream-sink"
	const path = "/organizations/first/projects/visible/environments/queued-s3-stream-sink-qa/pipelines/queued-s3-stream-sink-read:execute"
	const read = `{"type":"s3","operation":"read","key":"input.bin","format":"file"}`
	const contract = `{"name":"retained-file","representation":"file"}`
	const sink = `[{"kind":"sink","slug":"publish","sink":{"input":"read","data_source_ref":"remote","operation_type":"s3",
        "input_contract":%s,"idempotency_class":"naturally_idempotent","operation_inline":{"type":"s3","operation":"write"},
        "config":{"bucket":%q,"key":"output.bin","format":"file","overwrite":%t,"content_type":"application/octet-stream"}}}]`
	payload := bytes.Repeat([]byte("retained-s3"), 8192)
	var active atomic.Pointer[http.HandlerFunc]
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if handler := active.Load(); handler != nil {
			(*handler)(w, r)
			return
		}
		t.Errorf("unexpected S3 request %s %s", r.Method, r.URL.Path)
		http.NotFound(w, r)
	}))
	t.Cleanup(server.Close)
	previousTransport := http.DefaultTransport
	http.DefaultTransport = server.Client().Transport
	t.Cleanup(func() { http.DefaultTransport = previousTransport })
	credential, err := stack.Credentials.CreateStaticSecret(t.Context(), credentialssvc.CreateStaticSecretParams{
		Owner:          credentialssvc.CredentialOwner{OrgSlug: "first", DataSourceSlug: source},
		CredentialType: credentialssvc.StaticCredentialTypeS3,
		PlaintextJSON:  []byte(`{"access_key_id":"synthetic-s3-access","secret_access_key":"synthetic-s3-secret"}`),
	})
	require.NoError(t, err)
	_, err = db.Exec(t.Context(), `INSERT INTO data_sources (organization_id,credential_id,name,slug,type,is_active,config)
        SELECT 10,id,'Qualified S3 stream',$3,'s3',true,jsonb_build_object('endpoint',$1::text,'region','us-east-1',
            'bucket','owned-fixture','prefix','saved','allow_private_hosts',true,'force_path_style',true)
        FROM credentials WHERE organization_id=10 AND slug=$2`, server.URL, credential.Slug, source)
	require.NoError(t, err)
	seedQueuedReadPipeline(t, db, pipelineID, model.DataSourceTypeS3, source, source, "s3", read)
	replay := newQueuedReadReplayFixture(t, db, webhooks, webhookCipher, pipelineID, source, "s3", read)
	_, err = db.Exec(t.Context(), `
UPDATE data_source_refs SET required_capabilities=ARRAY['pipeline_source','pipeline_sink'] WHERE id=$1;
UPDATE pipeline_specs SET spec_jsonb=jsonb_set(spec_jsonb,'{steps,0,query,output_contract}',$2::jsonb) WHERE id=$1;
UPDATE pipeline_versions SET spec_jsonb=jsonb_set(spec_jsonb,'{steps,0,query,output_contract}',$2::jsonb) WHERE id=$1;
UPDATE pipeline_versions SET spec_jsonb=jsonb_set(spec_jsonb,'{steps,2,query,output_contract}',$2::jsonb) WHERE id=$1::bigint+100`,
		pgx.QueryExecModeSimpleProtocol, pipelineID, contract)
	require.NoError(t, err)
	logger := slog.New(slog.DiscardHandler)
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	dispatch := make(proposalDispatchFixture, 1)
	control, err := executionbroker.New(stack.Txm, cipher, dispatch, 10*time.Second, nil, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	isolated, err := executionbroker.New(postgres.NewTransactionManager(proposalExecutorPool(t, db)), cipher, dispatch,
		10*time.Second, connector.NewConnector, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	previousExecutor := *queuedExecutor
	*queuedExecutor = control
	t.Cleanup(func() {
		*queuedExecutor = previousExecutor
		require.NoError(t, isolated.Close())
		require.NoError(t, control.Close())
	})
	worker := consumer.NewPipelineRunExecutionWorker(pipelines, logger)
	for _, mode := range []string{"manual", "replay"} {
		for _, tc := range []struct {
			name, status, ledger string
			handoffs             int
			start, part, finish  int32
			abort, readback      int32
			uncertain, reconcile bool
		}{
			{"confirmed", "succeeded", "succeeded", 3, 1, 1, 1, 0, 0, false, false},
			{"source-incomplete", "failed", "", 1, 0, 0, 0, 0, 0, false, false},
			{"source-revoked", "canceled", "", 1, 0, 0, 0, 0, 0, false, false},
			{"outside-bucket", "failed", "", 2, 0, 0, 0, 0, 0, false, false},
			{"conditional-custom-endpoint", "failed", "", 2, 0, 0, 0, 0, 0, false, false},
			{"wrong-init-destination", "failed", "in_progress", 3, 1, 0, 0, 0, 0, true, false},
			{"revoked-after-init", "canceled", "in_progress", 3, 1, 0, 0, 0, 0, false, false},
			{"revoked-before-complete", "canceled", "in_progress", 3, 1, 1, 0, 0, 0, false, false},
			{"cleanup-after-part-failure", "failed", "in_progress", 3, 1, 1, 0, 1, 0, false, false},
			{"lost-completion", "failed", "in_progress", 3, 1, 1, 1, 0, 0, true, false},
			{"revoked-after-complete", "canceled", "in_progress", 3, 1, 1, 1, 0, 0, false, false},
			{"matching-readback", "succeeded", "succeeded", 3, 0, 0, 0, 0, 1, false, true},
			{"different-readback", "failed", "in_progress", 3, 0, 0, 0, 0, 1, false, true},
			{"revoked-during-readback", "canceled", "in_progress", 3, 0, 0, 0, 0, 1, false, true},
		} {
			t.Run(mode+"-"+tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()
				viaReplay := mode == "replay"
				token := issueToken(t, viaReplay)
				bucket := "owned-fixture"
				if tc.name == "outside-bucket" {
					bucket = "other-fixture"
				}
				_, err := db.Exec(ctx, `
UPDATE pipeline_specs SET spec_jsonb=jsonb_set(spec_jsonb,'{steps}',jsonb_build_array(spec_jsonb->'steps'->0) || $2::jsonb) WHERE id=$1;
UPDATE pipeline_versions SET spec_jsonb=jsonb_set(spec_jsonb,'{steps}',jsonb_build_array(spec_jsonb->'steps'->0) || $2::jsonb) WHERE id=$1;
UPDATE pipeline_versions SET spec_jsonb=jsonb_set(spec_jsonb,'{steps}',jsonb_build_array(spec_jsonb->'steps'->0,spec_jsonb->'steps'->1,spec_jsonb->'steps'->2) || $2::jsonb) WHERE id=$1::bigint+100`,
					pgx.QueryExecModeSimpleProtocol, pipelineID, fmt.Sprintf(sink, contract, bucket, tc.name != "conditional-custom-endpoint"))
				require.NoError(t, err)
				provider := &s3StreamProvider{
					scenario: tc.name,
					payload:  payload,
					revoke: func() error {
						_, err := db.Exec(ctx, "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(token))
						return err
					},
				}
				handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { provider.serve(t, w, r) })
				active.Store(&handler)
				defer active.Store(nil)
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
				var sourceRequest string
				for stage := range tc.handoffs {
					select {
					case err := <-done:
						var timeline string
						require.NoError(t, db.QueryRow(ctx, "SELECT timeline::text FROM pipeline_runs WHERE worker_job_id=$1", jobID).Scan(&timeline))
						t.Fatalf("run stopped before handoff %d: %v\n%s", stage+1, err, timeline)
					case <-ctx.Done():
						t.Fatalf("run did not dispatch to stage %d", stage+1)
					case id := <-dispatch:
						require.NoError(t, waitForFixtureExecution(ctx, db, id.String()))
						if stage == 0 {
							sourceRequest = id.String()
						} else if stage == 1 && tc.reconcile {
							seedS3StreamClaim(t, db, cipher, id.String(), pipelineID, run)
						}
						var kind string
						require.NoError(t, db.QueryRow(ctx, "SELECT kind FROM execution_requests WHERE id=$1", id.String()).Scan(&kind))
						wantKind := "delegated_pipeline_connector"
						if stage == 1 || stage == 2 && tc.reconcile {
							wantKind = "delegated_pipeline_s3_preparation"
						}
						require.Equal(t, wantKind, kind)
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
				require.Equal(t, tc.ledger, ledger)
				require.NotContains(t, string(raw), "bound-multipart-secret")
				var retained, sealed int
				require.NoError(t, db.QueryRow(ctx, "SELECT count(*), count(*) FILTER (WHERE sealed) FROM retained_file_streams WHERE request_id=$1", sourceRequest).Scan(&retained, &sealed))
				wantRetained := 1
				if tc.handoffs == 1 {
					wantRetained = 0
				}
				require.Equal(t, wantRetained, retained)
				require.Equal(t, retained, sealed)
				if tc.uncertain {
					var timeline pipelinerun.RunTimeline
					require.NoError(t, json.Unmarshal(raw, &timeline))
					require.NotNil(t, timeline.Failure)
					require.True(t, timeline.Failure.OutcomeUncertain)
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
				require.Equal(t, [5]int32{tc.start, tc.part, tc.finish, tc.abort, tc.readback},
					[5]int32{provider.starts.Load(), provider.parts.Load(), provider.completions.Load(), provider.aborts.Load(), provider.readbacks.Load()})
				require.Empty(t, dispatch)
			})
		}
	}
}

func seedS3StreamClaim(t *testing.T, db *pgxpool.Pool, cipher crypto.AES256, requestID string, pipelineID int64, run string) {
	t.Helper()
	var encrypted []byte
	require.NoError(t, db.QueryRow(t.Context(), "SELECT request_ciphertext FROM execution_requests WHERE id=$1", requestID).Scan(&encrypted))
	raw, err := cipher.Decrypt(encrypted)
	require.NoError(t, err)
	var envelope queriessvc.ConnectorExecutionRequest
	require.NoError(t, json.Unmarshal(raw, &envelope))
	key, ok := envelope.Parameters[sinkbinding.InternalIdempotencyKey].Value.(string)
	require.True(t, ok)
	require.NotEmpty(t, key)
	_, err = db.Exec(t.Context(), `INSERT INTO pipeline_sink_effects (project_environment_id,run_slug,sink_step_slug,idempotency_key,idempotency_class,replay_method,replay_decision)
        VALUES ($1,$2,'publish',$3,'naturally_idempotent','deterministic_external_write','execute_first_attempt')`, pipelineID, run, key)
	require.NoError(t, err)
}

type s3StreamProvider struct {
	scenario                                      string
	payload                                       []byte
	revoke                                        func() error
	starts, parts, completions, aborts, readbacks atomic.Int32
}

func (f *s3StreamProvider) serve(t *testing.T, w http.ResponseWriter, r *http.Request) {
	t.Helper()
	assert.Contains(t, r.Header.Get("Authorization"), "Credential=synthetic-s3-access/")
	if r.URL.Path == "/owned-fixture/saved/input.bin" {
		assert.Equal(t, http.MethodGet, r.Method)
		f.read(t, w, "source")
		return
	}
	assert.Equal(t, "/owned-fixture/saved/output.bin", r.URL.Path)
	query := r.URL.Query()
	if r.Method == http.MethodGet {
		f.readbacks.Add(1)
		f.read(t, w, "readback")
		return
	}
	if !query.Has("uploads") {
		assert.Equal(t, "bound-multipart-secret", query.Get("uploadId"))
	}
	w.Header().Set("Content-Type", "application/xml")
	switch {
	case r.Method == http.MethodPost && query.Has("uploads"):
		f.starts.Add(1)
		assert.Equal(t, "application/octet-stream", r.Header.Get("Content-Type"))
		key := "saved/output.bin"
		if f.scenario == "wrong-init-destination" {
			key = "saved/other.bin"
		}
		f.expire(t, "revoked-after-init")
		_, _ = fmt.Fprintf(w, `<InitiateMultipartUploadResult><Bucket>owned-fixture</Bucket><Key>%s</Key><UploadId>bound-multipart-secret</UploadId></InitiateMultipartUploadResult>`, key)
	case r.Method == http.MethodPut:
		f.parts.Add(1)
		assert.Equal(t, "1", query.Get("partNumber"))
		var body io.Reader = r.Body
		if strings.Contains(r.Header.Get("Content-Encoding"), "aws-chunked") {
			body = httputil.NewChunkedReader(body)
		}
		payload, err := io.ReadAll(body)
		if err != nil {
			t.Errorf("read multipart part: %v", err)
			return
		}
		assert.Equal(t, sha256.Sum256(f.payload), sha256.Sum256(payload))
		f.expire(t, "revoked-before-complete")
		if f.scenario == "cleanup-after-part-failure" {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, `<Error><Code>ServiceUnavailable</Code></Error>`)
			return
		}
		w.Header().Set("ETag", `"part-1"`)
	case r.Method == http.MethodPost:
		f.completions.Add(1)
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read completion request: %v", err)
			return
		}
		assert.Contains(t, string(body), "<PartNumber>1</PartNumber>")
		assert.Contains(t, string(body), "part-1")
		f.expire(t, "revoked-after-complete")
		if f.scenario == "lost-completion" {
			w.Header().Set("Content-Length", "2000")
			_, _ = io.WriteString(w, "<CompleteMultipartUploadResult>")
			return
		}
		_, _ = io.WriteString(w, `<CompleteMultipartUploadResult><Bucket>owned-fixture</Bucket><Key>saved/output.bin</Key><ETag>"object"</ETag></CompleteMultipartUploadResult>`)
	case r.Method == http.MethodDelete:
		f.aborts.Add(1)
		w.WriteHeader(http.StatusNoContent)
	default:
		t.Errorf("unexpected S3 request %s %s", r.Method, r.URL.Path)
		http.NotFound(w, r)
	}
}

func (f *s3StreamProvider) read(t *testing.T, w http.ResponseWriter, stage string) {
	t.Helper()
	w.Header().Set("Content-Length", fmt.Sprint(len(f.payload)))
	w.Header().Set("Content-Type", "application/octet-stream")
	payload := f.payload
	if stage == "source" {
		f.expire(t, "source-revoked")
		if f.scenario == "source-incomplete" {
			payload = payload[:64]
		}
	} else {
		f.expire(t, "revoked-during-readback")
		if f.scenario == "different-readback" {
			payload = bytes.Repeat([]byte("x"), len(payload))
		}
	}
	_, _ = w.Write(payload)
}

func (f *s3StreamProvider) expire(t *testing.T, scenario string) {
	t.Helper()
	if f.scenario == scenario {
		if err := f.revoke(); err != nil {
			t.Errorf("expire S3 authority: %v", err)
		}
	}
}
