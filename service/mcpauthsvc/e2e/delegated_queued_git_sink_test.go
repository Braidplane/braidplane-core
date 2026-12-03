package e2e

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/cgi" //nolint:gosec // Synthetic Git HTTP backend on the pinned Go toolchain.
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/gitsshfixture"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/pipelinewebhooksvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

func checkQueuedPlainGitSink(t *testing.T, db *pgxpool.Pool, credentials credentialssvc.Service, pipelines pipelinesvc.Service, webhooks *pipelinewebhooksvc.Service,
	cipher crypto.CredentialCipher, dispatch proposalDispatchFixture, executor *executionbroker.Broker,
	root, repo, git, providerToken, marker string, retained []byte, sshFixture *gitsshfixture.Server,
	request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	pipelineID, name := int64(9754), "git-https-sink"
	format, input, output := "csv", "data.csv", "output.csv"
	column := "qualified_id"
	auth := []byte(`{"auth_type":"https","username":"fixture","token":"` + providerToken + `"}`)
	if sshFixture != nil {
		pipelineID, name = 9755, "git-ssh-sink"
		column = "name"
		var err error
		auth, err = json.Marshal(map[string]string{
			"auth_type": "ssh", "ssh_private_key": sshFixture.EncryptedKey,
			"ssh_passphrase": gitsshfixture.Passphrase, "ssh_known_hosts": sshFixture.KnownHosts,
		})
		require.NoError(t, err)
	}
	contract := fmt.Sprintf(`{"name":"export-rows","representation":"rows","fields":[{"name":%q,"type":"string","required":true}]}`, column)
	if retained != nil {
		pipelineID, name = 9764, "git-https-file-sink"
		if sshFixture != nil {
			pipelineID, name = 9765, "git-ssh-file-sink"
		}
		format, input, output = "file", "payload.bin", "output.bin"
		contract = `{"name":"export-file","representation":"file"}`
	}
	source := name + "-provider"
	fileRead := fmt.Sprintf(`{"type":"git","operation":"read","path":%q,"format":%q}`, input, format)
	fileWrite := fmt.Sprintf(`{"type":"git","operation":"write","path":%q,"format":%q}`, output, format)
	sinkStep := fmt.Sprintf(`[{"kind":"sink","slug":"publish","sink":{"input":"read","data_source_ref":"destination","operation_type":"git",
        "input_contract":%s,"idempotency_class":"deduplicated_by_ledger","operation_ref":"pipeline-write",
        "config":{"path":%q,"format":%q,"branch":"main"}}}]`, contract, output, format)
	credential, err := credentials.CreateStaticSecret(t.Context(), credentialssvc.CreateStaticSecretParams{
		Owner: credentialssvc.CredentialOwner{OrgSlug: "first", DataSourceSlug: slug.Slug(source)}, CredentialType: credentialssvc.StaticCredentialTypeGit,
		PlaintextJSON: auth,
	})
	require.NoError(t, err)
	_, err = db.Exec(t.Context(), `INSERT INTO data_sources (organization_id,credential_id,name,slug,type,is_active,config)
        SELECT 10,id,'Qualified Git HTTPS sink',$1,'git',true,
            '{"repo_url":"https://git.example.test/fixture.git","default_branch":"main","allow_private_hosts":true}'
        FROM credentials WHERE organization_id=10 AND slug=$2`, source, credential.Slug)
	require.NoError(t, err)
	seedQueuedReadPipeline(t, db, pipelineID, model.DataSourceTypeGit, name, source, "git", fileRead)
	replay := newQueuedReadReplayFixture(t, db, webhooks, cipher, pipelineID, name, "git", fileRead)
	_, err = db.Exec(t.Context(), `UPDATE pipeline_specs SET spec_jsonb=jsonb_set(spec_jsonb,'{steps}',spec_jsonb->'steps' || $3::jsonb) WHERE id=$1;
        UPDATE pipeline_versions SET spec_jsonb=jsonb_set(spec_jsonb,'{steps}',spec_jsonb->'steps' || $3::jsonb) WHERE id IN ($1,$1::bigint+100);
        INSERT INTO data_source_refs (id,slug,name,data_source_type,required_capabilities,pipeline_spec_id)
            VALUES ($1::bigint+200,'destination','Git destination','git',ARRAY['pipeline_sink'],$1);
        INSERT INTO data_source_bindings (project_environment_id,data_source_ref_id,data_source_id,organization_id,project_id,pipeline_spec_id)
            SELECT $1,$1::bigint+200,id,10,11,$1 FROM data_sources WHERE slug=$2 AND organization_id=10;
        INSERT INTO queries (id,data_source_id,slug,name,data)
            SELECT $1::bigint+200,id,'pipeline-write','Write CSV',jsonb_build_object('statement',$4::text)
			FROM data_sources WHERE slug=$2 AND organization_id=10`, pgx.QueryExecModeSimpleProtocol, pipelineID, source, sinkStep, fileWrite)
	require.NoError(t, err)
	if retained != nil {
		_, err := db.Exec(t.Context(), `UPDATE pipeline_specs SET spec_jsonb=jsonb_set(spec_jsonb,'{steps,0,query,output_contract}',$2::jsonb) WHERE id=$1;
            UPDATE pipeline_versions SET spec_jsonb=jsonb_set(spec_jsonb,'{steps,0,query,output_contract}',$2::jsonb) WHERE id=$1;
            UPDATE pipeline_versions SET spec_jsonb=jsonb_set(spec_jsonb,'{steps,2,query,output_contract}',$2::jsonb) WHERE id=$1::bigint+100`,
			pgx.QueryExecModeSimpleProtocol, pipelineID, contract)
		require.NoError(t, err)
	}
	gitOutput := func(ctx context.Context, args ...string) ([]byte, error) {
		cmd := exec.CommandContext(ctx, git, args...)
		cmd.Dir = repo
		return cmd.CombinedOutput()
	}
	worker := consumer.NewPipelineRunExecutionWorker(pipelines, slog.New(slog.DiscardHandler))
	for _, viaReplay := range []bool{false, true} {
		run, wantStatus, wantLedger := "confirmed Git push", "succeeded", "succeeded"
		if viaReplay {
			run, wantStatus, wantLedger = "lost Git push acknowledgement", "failed", "in_progress"
		}
		t.Run(run, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			initial, err := gitOutput(ctx, "rev-parse", "HEAD")
			require.NoError(t, err)
			t.Cleanup(func() {
				_, err := gitOutput(context.WithoutCancel(ctx), "reset", "--hard", strings.TrimSpace(string(initial)))
				require.NoError(t, err)
			})
			var remote string
			var pushCount func() int32
			if sshFixture != nil {
				before := sshFixture.ReceivePacks.Load()
				sshFixture.Hooks.Store(&gitsshfixture.Hooks{DropPushReply: viaReplay})
				t.Cleanup(func() { sshFixture.Hooks.Store(nil) })
				remote = sshFixture.URL
				pushCount = func() int32 { return sshFixture.ReceivePacks.Load() - before }
			} else {
				var attempts atomic.Int32
				backend := &cgi.Handler{
					Path: git, Args: []string{"http-backend"},
					Env: []string{"GIT_PROJECT_ROOT=" + root, "GIT_HTTP_EXPORT_ALL=1", "REMOTE_USER=fixture"},
				}
				server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					user, token, ok := r.BasicAuth()
					if !ok || user != "fixture" || token != providerToken {
						t.Error("Git request did not use the saved synthetic credential")
						w.WriteHeader(http.StatusUnauthorized)
						return
					}
					if r.Method == http.MethodPost && r.URL.RequestURI() == "/fixture.git/git-receive-pack" {
						attempts.Add(1)
						if viaReplay {
							reply := httptest.NewRecorder()
							backend.ServeHTTP(reply, r)
							w.Header().Set("Content-Type", reply.Header().Get("Content-Type"))
							w.Header().Set("Content-Length", strconv.Itoa(reply.Body.Len()+64))
							w.WriteHeader(reply.Code)
							_, _ = w.Write(reply.Body.Bytes())
							return
						}
					}
					backend.ServeHTTP(w, r)
				}))
				t.Cleanup(server.Close)
				previousTransport := http.DefaultTransport
				http.DefaultTransport = server.Client().Transport
				t.Cleanup(func() { http.DefaultTransport = previousTransport })
				remote = server.URL + "/fixture.git"
				pushCount = attempts.Load
			}
			_, err = db.Exec(ctx, `UPDATE data_sources SET config=jsonb_build_object('repo_url',$1::text,'default_branch','main','allow_private_hosts',true),
                connection_test_revision=connection_test_revision+1 WHERE organization_id=10 AND slug=$2`, remote, source)
			require.NoError(t, err)
			token := issueToken(t, viaReplay)
			runSlug := "manual-git-push"
			var jobID int64
			var work func() error
			if viaReplay {
				runSlug = "replay-git-push"
				job := replay.enqueue(t, runSlug, token, true, request)
				jobID, work = job.ID, func() error { return replay.worker.Work(ctx, job) }
			} else {
				path := "/organizations/first/projects/visible/environments/queued-" + name + "-qa/pipelines/" + replay.pipeline + ":execute"
				request(t, http.MethodPost, path, token, `{"run_slug":"`+runSlug+`"}`, http.StatusAccepted)
				job := &river.Job[jobs.PipelineRunExecutionArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
				require.NoError(t, db.QueryRow(ctx, `UPDATE river_job job SET state='running' FROM pipeline_runs run
                    WHERE run.worker_job_id=job.id AND run.project_environment_id=$1 AND run.run_slug=$2 RETURNING job.id,job.args,job.queue`,
					pipelineID, runSlug).Scan(&job.ID, &job.EncodedArgs, &job.Queue))
				require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
				jobID, work = job.ID, func() error { return worker.Work(ctx, job) }
			}
			done := make(chan error, 1)
			go func() { done <- work() }()
			for step := range 2 {
				select {
				case err := <-done:
					var timeline string
					require.NoError(t, db.QueryRow(ctx, "SELECT timeline::text FROM pipeline_runs WHERE worker_job_id=$1", jobID).Scan(&timeline))
					t.Fatalf("Git fixture stopped before handoff (%v)\n%s", err, timeline)
				case <-ctx.Done():
					t.Fatal("Git fixture did not dispatch to the executor")
				case id := <-dispatch:
					require.NoError(t, waitForFixtureExecution(ctx, db, id.String()))
					_, err := executor.Process(ctx, id)
					require.NoError(t, err)
					if step == 0 && retained != nil {
						var digest string
						var size int64
						var chunks int
						err := db.QueryRow(ctx, `SELECT sha256,size_bytes,chunk_count FROM retained_file_streams
                            WHERE request_id=$1 AND sealed`, id).Scan(&digest, &size, &chunks)
						if err != nil {
							select {
							case <-done:
							case <-ctx.Done():
							}
							var timeline string
							_ = db.QueryRow(ctx, "SELECT timeline::text FROM pipeline_runs WHERE worker_job_id=$1", jobID).Scan(&timeline)
							t.Fatalf("Git fixture did not seal the source file: %v\n%s", err, timeline)
						}
						require.Equal(t, fmt.Sprintf("%x", sha256.Sum256(retained)), digest)
						require.EqualValues(t, len(retained), size)
						require.Greater(t, chunks, 1)
					}
				}
			}
			require.NoError(t, <-done)
			var status, ledger string
			var raw []byte
			require.NoError(t, db.QueryRow(ctx, `SELECT run.status,coalesce(effect.state,'none'),run.timeline
                FROM pipeline_runs run LEFT JOIN pipeline_sink_effects effect ON (effect.project_environment_id,effect.run_slug)=(run.project_environment_id,run.source_root_run_slug)
                    AND effect.sink_step_slug='publish' WHERE run.worker_job_id=$1`, jobID).Scan(&status, &ledger, &raw))
			require.Equal(t, wantStatus, status, string(raw))
			require.Equal(t, wantLedger, ledger)
			require.NotContains(t, string(raw), providerToken)
			content, err := gitOutput(ctx, "show", "HEAD:"+output)
			require.NoError(t, err)
			if retained != nil {
				require.Len(t, content, len(retained))
				require.Equal(t, sha256.Sum256(retained), sha256.Sum256(content))
			} else {
				require.Contains(t, string(content), marker)
			}
			parent, err := gitOutput(ctx, "rev-parse", "HEAD^1")
			require.NoError(t, err)
			require.Equal(t, string(initial), string(parent))
			if viaReplay {
				var timeline pipelinerun.RunTimeline
				require.NoError(t, json.Unmarshal(raw, &timeline))
				require.NotNil(t, timeline.Failure)
				require.Equal(t, pipelinerun.FailureReasonCodeSinkAcknowledgementUncertain, timeline.Failure.ReasonCode)
				require.True(t, timeline.Failure.AutomaticRetryProhibited)
				replay.checkUncertainOutcome(t, ctx, runSlug)
				require.ErrorIs(t, work(), authorization.ErrQueuedAuthorityLost)
			}
			require.EqualValues(t, 1, pushCount(), "unexpected push count for %s", runSlug)
		})
	}
}

func seedQueuedGitRetainedPayload(t *testing.T, repo string) []byte {
	t.Helper()
	const payloadSize = (1 << 20) + (128 << 10)
	payload := make([]byte, payloadSize)
	_, err := rand.Read(payload)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(repo, "payload.bin"), payload, 0o600))
	for _, args := range [][]string{
		{"add", "--", "payload.bin"},
		{"-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit", "--no-gpg-sign", "-m", "seed retained file"},
	} {
		cmd := exec.CommandContext(t.Context(), "git", args...)
		cmd.Dir = repo
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", output)
	}
	return payload
}
