package e2e

import (
	"context"
	"encoding/json"
	"fmt"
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

func checkQueuedWorkspaceNative(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, providers credentialssvc.ProviderRegistry,
	schemaJobs producer.DataSourceSchemaImportProducer, pipelines pipelinesvc.Service, webhooks *pipelinewebhooksvc.Service,
	webhookCipher crypto.CredentialCipher, queuedExecutor *queriessvc.ConnectorExecutor,
	request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	const pipelineID = 9801
	const source = "workspace-native-sink"
	const path = "/organizations/first/projects/visible/environments/queued-workspace-native-sink-qa/pipelines/queued-workspace-native-sink-read:execute"
	const read = `{"type":"google_workspace","resource":"file","operation":"read","file_id":"input-file","format":"json"}`
	const sink = `[{"kind":"sink","slug":"publish","sink":{"input":"read","data_source_ref":"remote","operation_type":"google_workspace",
        "input_contract":{"name":"native-rows","representation":"rows","fields":[{"name":"value","type":"string","required":true}]},
        "idempotency_class":"unsafe","operation_inline":{"type":"google_workspace","resource":%q,%s}}}]`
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
			name, resource, status string
			create, uncertain      bool
			dispatched, applied    int32
		}{
			{"create-document", "document", "succeeded", true, false, 1, 1},
			{"create-presentation", "presentation", "succeeded", true, false, 1, 1},
			{"update-document", "document", "succeeded", false, false, 1, 1},
			{"update-presentation-zero-matches", "presentation", "succeeded", false, false, 1, 0},
			{"folder-unverified", "presentation", "failed", true, false, 0, 0},
			{"foreign-metadata", "document", "failed", false, false, 0, 0},
			{"foreign-parent", "document", "failed", true, true, 1, 1},
			{"root-alias-in-create-reply", "presentation", "failed", true, true, 1, 1},
			{"wrong-presentation", "presentation", "failed", false, true, 1, 1},
			{"missing-replacement-reply", "document", "failed", false, true, 1, 1},
			{"lost-create-reply", "presentation", "failed", true, true, 1, 1},
			{"provider-denied", "presentation", "failed", false, false, 1, 0},
			{"revoked-after-metadata", "document", "canceled", true, false, 0, 0},
			{"changed-connection-after-metadata", "presentation", "canceled", false, false, 0, 0},
			{"revoked-after-write", "document", "canceled", false, false, 1, 1},
		} {
			mode := "manual"
			if viaReplay {
				mode = "replay"
			}
			t.Run(mode+"-"+tc.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()
				token := issueToken(t, viaReplay)
				operation := `"operation":"update","file_id":"target-file","match_text":"literal marker","content":"{{input}}"`
				if tc.create {
					operation = `"operation":"create","folder_id":"root","name":"Synthetic report"`
				}
				_, err := db.Exec(ctx, `
UPDATE pipeline_specs SET spec_jsonb=jsonb_set(spec_jsonb,'{steps}',jsonb_build_array(spec_jsonb->'steps'->0) || $2::jsonb) WHERE id=$1;
UPDATE pipeline_versions SET spec_jsonb=jsonb_set(spec_jsonb,'{steps}',jsonb_build_array(spec_jsonb->'steps'->0) || $2::jsonb) WHERE id=$1;
UPDATE pipeline_versions SET spec_jsonb=jsonb_set(spec_jsonb,'{steps}',jsonb_build_array(spec_jsonb->'steps'->0,spec_jsonb->'steps'->1,spec_jsonb->'steps'->2) || $2::jsonb) WHERE id=$1::bigint+100`,
					pgx.QueryExecModeSimpleProtocol, pipelineID, fmt.Sprintf(sink, tc.resource, operation))
				require.NoError(t, err)
				provider := &nativeWorkspaceProvider{
					scenario: tc.name,
					resource: tc.resource,
					create:   tc.create,
					revoke: func() error {
						_, err := db.Exec(ctx, "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(token))
						return err
					},
					changeConnection: func() error {
						_, err := db.Exec(ctx, "UPDATE data_sources SET connection_test_revision=connection_test_revision+1 WHERE organization_id=10 AND slug=$1", source)
						return err
					},
				}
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
				require.Equal(t, tc.dispatched, provider.writes.Load())
				require.Equal(t, tc.applied, provider.applied.Load())
				require.Empty(t, fixture.dispatch)
			})
		}
	}
}

type nativeWorkspaceProvider struct {
	scenario, resource       string
	create                   bool
	revoke, changeConnection func() error
	writes, applied          atomic.Int32
}

func (f *nativeWorkspaceProvider) serve(t *testing.T, w http.ResponseWriter, r *http.Request) {
	t.Helper()
	assert.Equal(t, "Bearer workspace-initial", r.Header.Get("Authorization"))
	mimeType := "application/vnd.google-apps." + f.resource
	switch r.URL.Path {
	case "/drive/v3/files/input-file":
		if r.URL.Query().Get("alt") == "media" {
			_, _ = io.WriteString(w, `[{"value":"synthetic"}]`)
		} else {
			_, _ = io.WriteString(w, `{"id":"input-file","name":"input.json","mimeType":"application/json","capabilities":{"canDownload":true}}`)
		}
	case "/drive/v3/files/root":
		assert.True(t, f.create)
		id := "resolved-root"
		if f.scenario == "folder-unverified" {
			id = "root"
		}
		if f.scenario == "revoked-after-metadata" {
			f.change(t, f.revoke)
		}
		_, _ = fmt.Fprintf(w, `{"id":%q,"mimeType":"application/vnd.google-apps.folder","capabilities":{"canAddChildren":true}}`, id)
	case "/drive/v3/files/target-file":
		assert.False(t, f.create)
		id := "target-file"
		if f.scenario == "foreign-metadata" {
			id = "different-file"
		}
		if f.scenario == "changed-connection-after-metadata" {
			f.change(t, f.changeConnection)
		}
		_, _ = fmt.Fprintf(w, `{"id":%q,"name":"Target","mimeType":%q,"capabilities":{"canEdit":true}}`, id, mimeType)
	case "/drive/v3/files":
		assert.True(t, f.create)
		assert.Equal(t, "www.googleapis.com", r.Host)
		assert.Contains(t, r.URL.Query().Get("fields"), "parents")
		f.writes.Add(1)
		checkNativeWorkspaceBody(t, r, fmt.Sprintf(`{"name":"Synthetic report","mimeType":%q,"parents":["resolved-root"]}`, mimeType))
		f.applied.Add(1)
		id, parent := "created-file", "resolved-root"
		switch f.scenario {
		case "foreign-parent":
			parent = "other-folder"
		case "root-alias-in-create-reply":
			id = "root"
		case "lost-create-reply":
			w.Header().Set("Content-Length", "2000")
			_, _ = io.WriteString(w, `{"id":`)
			return
		}
		_, _ = fmt.Fprintf(w, `{"id":%q,"name":"Synthetic report","mimeType":%q,"parents":[%q]}`, id, mimeType, parent)
	case "/v1/documents/target-file:batchUpdate", "/v1/presentations/target-file:batchUpdate":
		assert.False(t, f.create)
		f.writes.Add(1)
		host, route, idKey := "docs.googleapis.com", "/v1/documents/target-file:batchUpdate", "documentId"
		if f.resource == "presentation" {
			host, route, idKey = "slides.googleapis.com", "/v1/presentations/target-file:batchUpdate", "presentationId"
		}
		assert.Equal(t, host, r.Host)
		assert.Equal(t, route, r.URL.Path)
		checkNativeWorkspaceBody(t, r, `{"requests":[{"replaceAllText":{"containsText":{"text":"literal marker","matchCase":true},"replaceText":"[{\"value\":\"synthetic\"}]"}}]}`)
		if f.scenario == "provider-denied" {
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, `{"error":{"code":403,"message":"synthetic private diagnostic"}}`)
			return
		}
		id, reply := "target-file", `{"replaceAllText":{"occurrencesChanged":2}}`
		switch f.scenario {
		case "wrong-presentation":
			id = "different-file"
		case "missing-replacement-reply":
			reply = "{}"
		case "revoked-after-write":
			f.change(t, f.revoke)
		case "update-presentation-zero-matches":
			reply = `{"replaceAllText":{}}`
		}
		if f.scenario != "update-presentation-zero-matches" {
			f.applied.Add(1)
		}
		_, _ = fmt.Fprintf(w, `{%q:%q,"replies":[%s]}`, idKey, id, reply)
	default:
		t.Errorf("unexpected Workspace request %s %s", r.Method, r.URL.Path)
		http.NotFound(w, r)
	}
}

func (f *nativeWorkspaceProvider) change(t *testing.T, change func() error) {
	t.Helper()
	if err := change(); err != nil {
		t.Errorf("change current authority: %v", err)
	}
}

func checkNativeWorkspaceBody(t *testing.T, r *http.Request, expected string) {
	t.Helper()
	assert.Equal(t, http.MethodPost, r.Method)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		t.Errorf("read Workspace write: %v", err)
		return
	}
	assert.JSONEq(t, expected, string(body))
}
