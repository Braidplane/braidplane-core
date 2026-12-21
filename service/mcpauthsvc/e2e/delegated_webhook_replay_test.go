package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/admissionsvc"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	"github.com/Braidplane/braidplane-core/service/pipelineschedulesvc"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/pipelinewebhooksvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	transport "github.com/Braidplane/braidplane-core/transport/http"
)

type queuedWebhookExecutor struct {
	pipelinewebhooksvc.PipelineExecutor
	execute func(context.Context, *slug.Slug, json.RawMessage) (*pipelinesvc.PipelineRunDetail, error)
}

func (e *queuedWebhookExecutor) ExecuteVerifiedEvent(ctx context.Context, org, project, environment, pipeline slug.Slug, run *slug.Slug, actor model.EventActor, source pipelinerun.RunSourceSummary, runtime map[string]any, input json.RawMessage) (*pipelinesvc.PipelineRunDetail, error) {
	if e.execute == nil {
		return e.PipelineExecutor.ExecuteVerifiedEvent(ctx, org, project, environment, pipeline, run, actor, source, runtime, input)
	}
	return e.execute(ctx, run, input)
}

func (e *queuedWebhookExecutor) ExecuteVerifiedEventVersion(ctx context.Context, org, project, environment, pipeline slug.Slug, version string, run *slug.Slug, actor model.EventActor, source pipelinerun.RunSourceSummary, runtime map[string]any, input json.RawMessage) (*pipelinesvc.PipelineRunDetail, error) {
	if e.execute == nil {
		return e.PipelineExecutor.ExecuteVerifiedEventVersion(ctx, org, project, environment, pipeline, version, run, actor, source, runtime, input)
	}
	return e.execute(ctx, run, input)
}

func checkQueuedWebhookReplay(t *testing.T, db *pgxpool.Pool, service *pipelinewebhooksvc.Service,
	executor *queuedWebhookExecutor, cipher crypto.CredentialCipher, scheduler *pipelineschedulesvc.Service, sources datasourcessvc.Service, stack *datasourcee2e.Stack,
	request func(*testing.T, string, string, string, string, int) string,
	issueToken func(*testing.T, slug.Slug, mcpauthsvc.ConsentDecision) mcpauthsvc.TokenPair,
	machineToken string, executeProvider *func(context.Context) (*result.ExecutionResult, error), isolatedExecutor *queriessvc.ConnectorExecutor,
	server *transport.Server, tokens *mcpauthsvc.TokenService, admission *observedAdmission,
) {
	t.Helper()
	const path = "/organizations/first/projects/visible/environments/replay-qa/pipeline-triggers/replay-trigger/deliveries/"
	exec := func(t *testing.T, query string, args ...any) {
		t.Helper()
		_, err := db.Exec(t.Context(), query, args...)
		require.NoError(t, err)
	}
	exec(t, `
INSERT INTO environments (id,organization_id,slug,name) VALUES (971,10,'replay-qa','Replay QA');
INSERT INTO project_environments (id,organization_id,project_id,environment_id) VALUES (971,10,11,971);
INSERT INTO pipeline_specs (id,project_id,slug,name,spec_jsonb,source_path,source_ref,last_applied_commit)
    VALUES (972,11,'replay-pipeline','Synthetic replay','{}','pipelines/replay.json','refs/heads/main',repeat('a',40));
INSERT INTO pipeline_versions (id,project_id,pipeline_slug,spec_jsonb,spec_hash) VALUES (972,11,'replay-pipeline','{}',repeat('a',64));
UPDATE pipeline_specs SET current_version_id=972 WHERE id=972;
INSERT INTO pipeline_deployments (id,project_id,project_environment_id,pipeline_slug,current_version_id,deployed_by_actor_type,deployed_by_actor_slug)
    VALUES (972,11,971,'replay-pipeline',972,'user','member');
INSERT INTO pipeline_triggers (id,project_id,project_environment_id,pipeline_id,pipeline_slug,slug,name,trigger_type,enabled,revision,
    version_policy,receiver_id,webhook_verification_strategy,webhook_input_mappings,created_by_actor_type,updated_by_actor_type)
    VALUES (973,11,971,972,'replay-pipeline','replay-trigger','Synthetic webhook','webhook',true,1,
        'latest_deployed','replay-receiver','hmac_sha256','[]','system','system');
INSERT INTO roles (id,organization_id,name,slug) VALUES (971,10,'Delivery replayer','delivery-replayer'),(972,10,'Replay executor','replay-executor');
INSERT INTO permissions (resource,action) VALUES ('pipeline_triggers','update'),('pipelines','execute') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 971,id FROM permissions WHERE (resource,action)=('pipeline_triggers','update');
INSERT INTO role_permissions (role_id,permission_id) SELECT 972,id FROM permissions WHERE (resource,action)=('pipelines','execute');
INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
    VALUES (10,19,971,'resource','pipeline_triggers',973),(10,19,972,'resource','pipelines',972);
INSERT INTO authorization_scoped_grants (organization_id,api_key_id,role_id,scope,target_kind,target_id)
    VALUES (10,15,971,'resource','pipeline_triggers',973),(10,15,972,'resource','pipelines',972);
`)
	t.Run("secret rotation review", func(t *testing.T) {
		admission.afterWriteCheck = func(context.Context) error { return admissionsvc.ErrAdmissionDenied }
		t.Cleanup(func() { admission.afterWriteCheck = nil })
		const review = "/organizations/first/projects/visible/environments/replay-qa/pipeline-triggers/replay-trigger/webhook-secret/rotate"
		const tool = "prepare_pipeline_webhook_secret_rotation"
		const args = `{"path":{"project_slug":"visible","environment_slug":"replay-qa","pipeline_trigger_slug":"replay-trigger"}}`
		const want = `{"pipeline_slug":"replay-pipeline","review_url":"https://api.example.test/orgs/first/projects/visible/environments/replay-qa/pipeline-triggers/replay-trigger/webhook-secret/rotate"}`
		user := issueToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		reader := issueToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
		call := newMCPFixtureCallForVersion(t, server, tokens, "2026-07-28")
		legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
		for _, token := range []string{user, machineToken} {
			require.JSONEq(t, want, request(t, http.MethodGet, review, token, "", http.StatusOK))
			require.JSONEq(t, want, mcpStructuredResult(t, call(token, tool, args, http.StatusOK)))
			require.JSONEq(t, want, mcpStructuredResult(t, legacy(token, tool, args, http.StatusOK)))
			request(t, http.MethodPost, review, token, "", http.StatusForbidden)
		}
		require.Contains(t, call(reader, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
		exec(t, `DELETE FROM authorization_scoped_grants WHERE api_key_id=15 AND role_id=972`)
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(t.Context()), `INSERT INTO authorization_scoped_grants
                (organization_id,api_key_id,role_id,scope,target_kind,target_id) VALUES (10,15,972,'resource','pipelines',972)`)
			require.NoError(t, err)
		})
		require.Contains(t, call(machineToken, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
		request(t, http.MethodGet, review, machineToken, "", http.StatusForbidden)
		var keys int
		require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM pipeline_webhook_secret_versions WHERE pipeline_trigger_id=973`).Scan(&keys))
		require.Zero(t, keys)
	})
	seedEvent := func(t *testing.T, name string, event json.RawMessage) {
		t.Helper()
		identity, err := json.Marshal([2]string{"replay-receiver", name})
		require.NoError(t, err)
		payload, err := json.Marshal(map[string]any{"event_input": event, "runtime_input": map[string]any{}})
		require.NoError(t, err)
		envelope, err := cipher.Seal(crypto.CredentialScope{
			Tenant: "first", Resource: string(identity), Purpose: "pipeline-webhook-envelope", SchemaVersion: 1,
		}, payload)
		require.NoError(t, err)
		exec(t, `INSERT INTO pipeline_webhook_deliveries
            (organization_id,project_id,project_environment_id,pipeline_trigger_id,receiver_id,delivery_id,payload_digest,payload_size_bytes,
            key_version,trigger_revision,pipeline_slug,version_policy,run_slug,status,encrypted_envelope,envelope_expires_at,received_at,
            retry_enabled,retry_max_attempts,retry_backoff_strategy,retry_initial_delay_seconds,retry_max_delay_seconds,retryable_failure_kinds)
            VALUES (10,11,971,973,'replay-receiver',$1,repeat('a',64),1,1,1,'replay-pipeline','latest_deployed',$1,'failed',
                $2,now()+interval '1 hour',now(),true,3,'fixed',1,1,ARRAY['data_source'])`, name, envelope)
	}
	seed := func(t *testing.T, name string) {
		t.Helper()
		seedEvent(t, name, json.RawMessage(`{"value":"synthetic"}`))
	}
	loadJob := func(t *testing.T, delivery string, attempt int, finalize bool) *river.Job[jobs.PipelineWebhookDeliveryArgs] {
		t.Helper()
		job := &river.Job[jobs.PipelineWebhookDeliveryArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
		require.NoError(t, db.QueryRow(t.Context(), `
            SELECT id, args, queue FROM river_job WHERE kind='pipeline_webhook_delivery' AND args->>'delivery_id'=$1
                AND (args->>'run_attempt')::integer=$2 AND COALESCE((args->>'finalize_only')::boolean,false)=$3
                AND NOT COALESCE((args->>'cleanup')::boolean,false)`, delivery, attempt, finalize).Scan(&job.ID, &job.EncodedArgs, &job.Queue))
		require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
		require.True(t, job.Args.Delegated)
		require.Equal(t, jobs.DelegatedWebhookReplayQueue, job.Queue)
		return job
	}
	worker := consumer.NewPipelineWebhookDeliveryWorker(service, slog.New(slog.DiscardHandler))
	txm := postgres.NewTransactionManager(db)
	t.Run("retired pre-intake webhook retry", func(t *testing.T) {
		const root = "old-queued-webhook"
		seed(t, root)
		exec(t, `UPDATE pipeline_webhook_deliveries SET status='accepted',attempt_number=3,decision_reason='retryable_failure_kind'
			WHERE receiver_id='replay-receiver' AND delivery_id=$1`, root)
		exec(t, `INSERT INTO pipeline_runs(project_environment_id,project_id,api_version,pipeline_slug,
                run_slug,source_environment_slug,status,duration_ms,step_slug,timeline,source_type,
                source_webhook_delivery_id,source_root_run_slug,source_attempt_number)
            SELECT d.project_environment_id,d.project_id,'v1',d.pipeline_slug,
                CASE WHEN n=1 THEN d.run_slug ELSE d.run_slug||'-retry-'||n END,'replay-qa',
                CASE WHEN n=3 THEN 'queued' ELSE 'failed' END,0,'','{}','webhook',d.id,d.run_slug,n
            FROM pipeline_webhook_deliveries d CROSS JOIN generate_series(1,3) n
            WHERE receiver_id='replay-receiver' AND delivery_id=$1`, root)
		exec(t, "DELETE FROM pipeline_runs WHERE project_environment_id=971 AND run_slug=$1", root+"-retry-3")
		args := jobs.PipelineWebhookDeliveryArgs{ReceiverID: "replay-receiver", DeliveryID: root, RunAttempt: 3}
		require.NoError(t, db.QueryRow(t.Context(), `
			INSERT INTO river_job(kind,queue,max_attempts,args) VALUES ($1,$2,1,$3) RETURNING id`,
			args.Kind(), args.InsertOpts().Queue, args).Scan(&args.WorkerJobID))
		require.NoError(t, service.ExecuteDelivery(t.Context(), args))
		require.NoError(t, service.ExecuteDelivery(t.Context(), args))
		_, err := scheduler.DispatchDueSchedules(t.Context(), time.Now().UTC())
		require.NoError(t, err)
		var status, lastRun, reason string
		require.NoError(t, db.QueryRow(t.Context(), `
			SELECT status,final_attempt_run_slug,decision_reason FROM pipeline_run_logical_closures
			WHERE project_environment_id=971 AND root_run_slug=$1`, root).Scan(&status, &lastRun, &reason))
		require.Equal(t, "failed", status)
		require.Equal(t, root+"-retry-2", lastRun)
		require.Equal(t, "queued_run_slug_reserved", reason)
	})
	for _, name := range []string{"allowed-retry", "revoked-retry", "retired-retry", "expired-during-run", "finalize-allowed", "finalize-expired", "permission-lost", "tampered-job", "changed-envelope", "changed-during-run", "legacy-queue"} {
		t.Run(name, func(t *testing.T) {
			seed(t, name)
			token := issueToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			if name == "allowed-retry" {
				token = machineToken
			}
			reader := issueToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
			replay := path + name + "/replay"
			request(t, http.MethodPost, replay, reader, "{}", http.StatusForbidden)
			request(t, http.MethodPost, strings.Replace(replay, "/first/", "/second/", 1), token, "{}", http.StatusUnauthorized)
			if name == "allowed-retry" || name == "revoked-retry" {
				const tool = "replay_pipeline_webhook_delivery"
				version := "2026-07-28"
				if name == "allowed-retry" {
					version = "2025-11-25"
				}
				call := newMCPFixtureCallForVersion(t, server, tokens, version)
				args := fmt.Sprintf(`{"path":{"project_slug":"visible","environment_slug":"replay-qa","pipeline_trigger_slug":"replay-trigger","delivery_id":%q}}`, name)
				requireMCPErrorCode(t, call(reader, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
				if name == "allowed-retry" {
					exec(t, `DELETE FROM role_permissions WHERE role_id=972`)
					requireMCPErrorCode(t, call(token, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
					exec(t, `INSERT INTO role_permissions (role_id,permission_id)
					    SELECT 972,id FROM permissions WHERE (resource,action)=('pipelines','execute')`)
				}
				body := mcpStructuredResult(t, call(token, tool, args, http.StatusOK))
				require.JSONEq(t, fmt.Sprintf(`{"delivery_id":%q,"trigger_slug":"replay-trigger","pipeline_slug":"replay-pipeline","attempt_number":2,"status":"queued"}`, name), body)
				again := call(token, tool, args, http.StatusOK)
				requireMCPErrorCode(t, again, "PIPELINE_WEBHOOK_REPLAY_UNAVAILABLE")
				require.NotContains(t, again, "delivery_not_terminal")
			} else {
				require.Contains(t, request(t, http.MethodPost, replay, token, "{}", http.StatusOK), "queued")
			}
			job := loadJob(t, name, 2, false)
			expire := func(ctx context.Context) error {
				_, err := db.Exec(ctx, `UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1`, oauthflow.HashState(token))
				return err
			}
			calls := 0
			executor.execute = func(ctx context.Context, run *slug.Slug, input json.RawMessage) (*pipelinesvc.PipelineRunDetail, error) {
				require.JSONEq(t, `{"value":"synthetic"}`, string(input))
				calls++
				if name == "allowed-retry" {
					require.NoError(t, authorization.RunQueuedPublication(ctx, txm, func(ctx context.Context, _ postgres.DBTX) error {
						_, err := db.Exec(ctx, `SELECT id FROM pipeline_webhook_deliveries
                            WHERE receiver_id='replay-receiver' AND delivery_id=$1 FOR UPDATE NOWAIT`, name)
						var lockError *pgconn.PgError
						require.ErrorAs(t, err, &lockError)
						require.Equal(t, "55P03", lockError.Code, "expiry must wait for result publication")
						return nil
					}))
				}
				outcome := &pipelinesvc.PipelineRunDetail{Metadata: pipelinesvc.PipelineRunMetadata{RunSlug: run.String(), Status: "succeeded", PipelineVersionSpecHash: strings.Repeat("a", 64), StartedAt: time.Now().UTC()}}
				if strings.HasSuffix(name, "-retry") && calls == 1 {
					outcome.Metadata.Status = "failed"
					kind := "data_source"
					outcome.Metadata.FailureKind = &kind
					outcome.Timeline.Failure = &pipelinerun.FailureContext{Kind: "data_source"}
				}
				if name == "expired-during-run" {
					return outcome, expire(ctx)
				}
				if name == "changed-during-run" {
					_, err := db.Exec(ctx, `UPDATE pipeline_webhook_deliveries SET encrypted_envelope=convert_to('changed','UTF8')
                        WHERE receiver_id='replay-receiver' AND delivery_id=$1`, name)
					return outcome, err
				}
				return outcome, nil
			}
			t.Cleanup(func() { executor.execute = nil })
			if strings.HasPrefix(name, "finalize-") {
				// A terminal run with a running delivery models a crash before delivery finalization.
				exec(t, `UPDATE pipeline_webhook_deliveries SET status='running' WHERE delivery_id=$1 AND receiver_id='replay-receiver'`, name)
				exec(t, `UPDATE pipeline_runs SET status='succeeded', ended_at=now(),
                    pipeline_version_id=972,pipeline_version_spec_hash=repeat('a',64),
                    timeline=jsonb_set(timeline,'{status}','"succeeded"') WHERE worker_job_id=$1`, job.ID)
				_, err := scheduler.DispatchDueSchedules(t.Context(), time.Now().UTC())
				require.NoError(t, err)
				job = loadJob(t, name, 2, true)
				if name == "finalize-expired" {
					require.NoError(t, expire(t.Context()))
				}
			}
			if name == "permission-lost" {
				exec(t, `DELETE FROM role_permissions WHERE role_id=972`)
				t.Cleanup(func() {
					_, err := db.Exec(context.WithoutCancel(t.Context()), `INSERT INTO role_permissions (role_id,permission_id)
                        SELECT 972,id FROM permissions WHERE (resource,action)=('pipelines','execute')`)
					require.NoError(t, err)
				})
			}
			if name == "tampered-job" {
				job.ID++
			}
			if name == "legacy-queue" {
				exec(t, "UPDATE river_job SET queue=$1 WHERE id=$2", jobs.LegacyDelegatedWebhookReplayQueue, job.ID)
				job.Queue = jobs.LegacyDelegatedWebhookReplayQueue
			}
			if name == "changed-envelope" {
				exec(t, `UPDATE pipeline_webhook_deliveries SET encrypted_envelope=convert_to('changed','UTF8')
                    WHERE receiver_id='replay-receiver' AND delivery_id=$1`, name)
			}
			if name == "retired-retry" {
				exec(t, `INSERT INTO pipeline_runs(project_environment_id,project_id,api_version,pipeline_slug,
                    run_slug,source_environment_slug,status,duration_ms,step_slug,timeline)
                    VALUES (971,11,'v1','replay-pipeline','retired-retry-retry-3','replay-qa','queued',0,'','{}');
                    DELETE FROM pipeline_runs WHERE project_environment_id=971 AND run_slug='retired-retry-retry-3'`)
			}
			err := worker.Work(t.Context(), job)
			if name == "allowed-retry" || name == "revoked-retry" {
				require.NoError(t, err)
				exec(t, `DELETE FROM river_job WHERE id=$1`, job.ID)
				job = loadJob(t, name, 3, false)
				if name == "revoked-retry" {
					exec(t, `UPDATE mcp_oauth_grants SET revoked_at=clock_timestamp()
                       WHERE grant_id=(SELECT grant_id FROM mcp_oauth_credentials WHERE credential_hash=$1)`, oauthflow.HashState(token))
				}
				err = worker.Work(t.Context(), job)
			}
			var status, reason string
			require.NoError(t, db.QueryRow(t.Context(), `SELECT status,COALESCE(decision_reason,'') FROM pipeline_webhook_deliveries
                WHERE receiver_id='replay-receiver' AND delivery_id=$1`, name).Scan(&status, &reason))
			switch name {
			case "retired-retry":
				require.NoError(t, err)
				require.Equal(t, "failed", status)
				require.Equal(t, "run_slug_reserved", reason)
				_, err = scheduler.DispatchDueSchedules(t.Context(), time.Now().UTC())
				require.NoError(t, err)
				var attempt, pending, cleanups int
				require.NoError(t, db.QueryRow(t.Context(), `SELECT attempt_number FROM pipeline_webhook_deliveries
                    WHERE receiver_id='replay-receiver' AND delivery_id=$1`, name).Scan(&attempt))
				require.Equal(t, 2, attempt, "keep the failed owner")
				require.NoError(t, db.QueryRow(t.Context(), `
                    SELECT count(*) FILTER (WHERE args->>'run_attempt'='3' OR args->>'finalize_only'='true'),
                           count(*) FILTER (WHERE args->>'cleanup'='true')
                    FROM river_job WHERE kind='pipeline_webhook_delivery' AND args->>'delivery_id'=$1`, name).Scan(&pending, &cleanups))
				require.Zero(t, pending)
				require.Equal(t, 1, cleanups)
			case "allowed-retry", "finalize-allowed":
				require.NoError(t, err)
				require.Equal(t, "succeeded", status)
			case "tampered-job":
				require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
				require.Equal(t, "accepted", status)
			case "changed-envelope", "changed-during-run":
				require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
				require.Equal(t, "rejected", status)
			default:
				require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
				require.Equal(t, "rejected", status)
				require.Equal(t, "queued_authority_unavailable", reason)
			}
			expectedCalls := map[string]int{"allowed-retry": 2, "revoked-retry": 1, "retired-retry": 1, "expired-during-run": 1, "changed-during-run": 1}
			require.Equal(t, expectedCalls[name], calls)
			if status == "rejected" && name != "finalize-expired" {
				var closures int
				require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM pipeline_run_logical_closures
                    WHERE project_environment_id=971 AND root_run_slug=$1`, name).Scan(&closures))
				require.Zero(t, closures, "a refusal must not dispatch a downstream completion trigger")
			}
			if name == "revoked-retry" {
				var blocked int
				require.NoError(t, db.QueryRow(t.Context(), `
					SELECT count(*) FROM pipeline_run_terminal_obligations
					WHERE project_environment_id=971 AND root_run_slug=$1 AND NOT excluded AND resolved_at IS NULL
				`, name).Scan(&blocked))
				require.Zero(t, blocked, "refused retries must remain eligible for retention cleanup")
			}
		})
	}
	t.Run("provider dispatch", func(t *testing.T) {
		params := datasourcee2e.NewPostgresDataSourceParams("queued-replay-source", "Replay source")
		params.ConfigJSON = json.RawMessage(`{"host":"queued-schema.example.test","port":5432,"database":"app","ssl_mode":"verify-full"}`)
		_, err := sources.Create(t.Context(), "first", model.SystemEventActor(), params)
		require.NoError(t, err)
		const spec = `{
			"metadata":{"slug":"replay-pipeline","name":"Synthetic replay"},
			"steps":[
				{"kind":"input","slug":"event","input":{"output_contract":{"name":"event-payload","representation":"json","root_shape":"object","fields":[{"name":"value","type":"string","required":true}]}}},
				{"kind":"transform","slug":"project","transform":{"inputs":{"input":"event"},"sql":"SELECT value FROM input","output_kind":"rows",
					"input_contract":{"name":"event-payload","representation":"json","root_shape":"object","fields":[{"name":"value","type":"string","required":true}]},
					"output_contract":{"name":"projected-event","representation":"rows","fields":[{"name":"value","type":"string","required":true}]}}},
				{"kind":"query","slug":"read","query":{"data_source_ref":"warehouse","operation_type":"sql","operation_ref":"fetch-replay","parameters":{"count":"$steps.project.row_count"}}}
			]
		}`
		exec(t, `UPDATE pipeline_specs SET spec_jsonb=$1 WHERE id=972`, spec)
		exec(t, `UPDATE pipeline_versions SET spec_jsonb=$1 WHERE id=972`, spec)
		exec(t, `
INSERT INTO pipeline_references (id,project_id,slug,name,current_version_id) VALUES (972,11,'replay-pipeline','Synthetic replay',972);
INSERT INTO data_source_refs (id,slug,name,data_source_type,required_capabilities,pipeline_spec_id)
	VALUES (974,'warehouse','Warehouse','postgres',ARRAY['pipeline_source'],972);
INSERT INTO data_source_bindings (project_environment_id,data_source_ref_id,data_source_id,organization_id,project_id,pipeline_spec_id)
	SELECT 971,974,id,10,11,972 FROM data_sources WHERE slug='queued-replay-source' AND organization_id=10;
INSERT INTO queries (id,data_source_id,slug,name,data)
	SELECT 975,id,'fetch-replay','Fetch replay',jsonb_build_object('statement','{"type":"postgres","sql":"SELECT {{count}} AS count"}'::text)
	FROM data_sources WHERE slug='queued-replay-source' AND organization_id=10;
INSERT INTO query_parameters (query_id,slug,name,data_type,is_required) VALUES (975,'count','Count','integer',true);
`)
		for _, name := range []string{"allowed-dispatch", "changed-before-dispatch"} {
			t.Run(name, func(t *testing.T) {
				seed(t, name)
				exec(t, `INSERT INTO pipeline_runs
					(project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,api_version,
					pipeline_slug,run_slug,source_type,source_environment_slug,source_root_run_slug,status,duration_ms,step_slug,timeline,ended_at)
					VALUES (11,971,972,repeat('a',64),'v1','replay-pipeline',$1,'webhook','replay-qa',$1,'failed',0,'read',
						jsonb_build_object('execution_context',jsonb_build_object('at',now())),now())`, name)
				token := issueToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
				request(t, http.MethodPost, path+name+"/replay", token, "{}", http.StatusOK)
				calls := 0
				*executeProvider = func(ctx context.Context) (*result.ExecutionResult, error) {
					if name == "changed-before-dispatch" {
						_, err := db.Exec(ctx, `UPDATE pipeline_webhook_deliveries SET encrypted_envelope=convert_to('changed','UTF8')
							WHERE receiver_id='replay-receiver' AND delivery_id=$1`, name)
						if err != nil {
							return nil, err
						}
					}
					if !providercall.HasCheck(ctx) {
						return nil, authorization.ErrQueuedAuthorityLost
					}
					if err := providercall.Check(ctx); err != nil {
						return nil, err
					}
					calls++
					return result.NewSQLResult("postgres", &result.SQLResult{ColumnNames: []string{"synthetic_column"}}, 0, nil), nil
				}
				t.Cleanup(func() { *executeProvider = nil })
				err := worker.Work(t.Context(), loadJob(t, name, 2, false))
				var status string
				require.NoError(t, db.QueryRow(t.Context(), `SELECT status FROM pipeline_webhook_deliveries
					WHERE receiver_id='replay-receiver' AND delivery_id=$1`, name).Scan(&status))
				if name == "allowed-dispatch" {
					require.NoError(t, err)
					require.Equal(t, "succeeded", status)
					require.Equal(t, 1, calls)
				} else {
					require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
					require.Equal(t, "rejected", status)
					require.Zero(t, calls)
				}
			})
		}
		t.Run("isolated", func(t *testing.T) {
			checkIsolatedWebhookReplay(t, db, stack, spec, path, seed, seedEvent, loadJob, worker.Work, request, issueToken, machineToken, isolatedExecutor, executor)
		})
	})
}

func checkIsolatedWebhookReplay(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, spec, path string,
	seed func(*testing.T, string), seedEvent func(*testing.T, string, json.RawMessage),
	loadJob func(*testing.T, string, int, bool) *river.Job[jobs.PipelineWebhookDeliveryArgs],
	work func(context.Context, *river.Job[jobs.PipelineWebhookDeliveryArgs]) error,
	request func(*testing.T, string, string, string, string, int) string,
	issueToken func(*testing.T, slug.Slug, mcpauthsvc.ConsentDecision) mcpauthsvc.TokenPair,
	machineToken string, executor *queriessvc.ConnectorExecutor, replayExecutor *queuedWebhookExecutor,
) {
	t.Helper()
	credential, err := stack.Credentials.CreateStaticSecret(t.Context(), credentialssvc.CreateStaticSecretParams{
		Owner:          credentialssvc.CredentialOwner{OrgSlug: "first", DataSourceSlug: "isolated-replay-source"},
		CredentialType: credentialssvc.StaticCredentialTypeHTTP, PlaintextJSON: []byte(`{"bearer_token":"synthetic-replay-token"}`),
	})
	require.NoError(t, err)
	var sourceID int64
	require.NoError(t, db.QueryRow(t.Context(), `INSERT INTO data_sources (organization_id,credential_id,name,slug,type,is_active,config)
		SELECT 10,id,'Replay HTTP source','isolated-replay-source','http',true,'{"base_url":"https://invalid.example.test"}'
		FROM credentials WHERE organization_id=10 AND slug=$1 RETURNING id`, credential.Slug).Scan(&sourceID))
	apply := func(t *testing.T, query string, args ...any) {
		t.Helper()
		_, err := db.Exec(t.Context(), query, args...)
		require.NoError(t, err)
	}
	compiledSpec := strings.Replace(spec, `"operation_type":"sql"`, `"operation_type":"http"`, 1)
	apply(t, `UPDATE pipeline_specs SET spec_jsonb=$1 WHERE id=972`, compiledSpec)
	apply(t, `UPDATE pipeline_versions SET spec_jsonb=$1 WHERE id=972`, compiledSpec)
	apply(t, `UPDATE data_source_refs SET data_source_type='http' WHERE id=974`)
	apply(t, `UPDATE data_source_bindings SET data_source_id=$1 WHERE data_source_ref_id=974`, sourceID)
	apply(t, `WITH saved AS (
		INSERT INTO queries (data_source_id,slug,name,data)
		SELECT $1,slug,name,jsonb_build_object('statement',$2::text) FROM queries WHERE id=975 RETURNING id
	)
	INSERT INTO query_parameters (query_id,slug,name,data_type,is_required)
	SELECT saved.id,p.slug,p.name,p.data_type,p.is_required FROM saved CROSS JOIN query_parameters p WHERE p.query_id=975`, sourceID,
		`{"type":"http","method":"GET","path":"/first","query_params":{"count":"{{count}}"}}`)

	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	logger := slog.New(slog.DiscardHandler)
	dispatch := make(proposalDispatchFixture, 1)
	broker, err := executionbroker.New(stack.Txm, cipher, dispatch, 15*time.Second, nil, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	isolated, err := executionbroker.New(postgres.NewTransactionManager(proposalExecutorPool(t, db)), cipher, dispatch,
		15*time.Second, connector.NewConnector, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	*executor = broker
	t.Cleanup(func() {
		*executor = nil
		require.NoError(t, isolated.Close())
	})
	for _, tc := range []struct {
		name        string
		machine     bool
		first, next int32
	}{
		{name: "allowed-user", first: 1, next: 1},
		{name: "allowed-machine", machine: true, first: 1, next: 1},
		{name: "allowed-retry-after-original-job-removal", first: 1, next: 1},
		{name: "changed-envelope"},
		{name: "changed-attempt"},
		{name: "expired-grant"},
		{name: "lost-trigger-permission"},
		{name: "lost-pipeline-permission"},
		{name: "changed-before-follow-up", first: 1},
		{name: "revoked-during-response", first: 1, next: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			name := "isolated-" + tc.name
			seed(t, name)
			apply(t, `INSERT INTO pipeline_runs (project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,api_version,
				pipeline_slug,run_slug,source_type,source_environment_slug,source_root_run_slug,status,duration_ms,step_slug,timeline,ended_at)
				VALUES (11,971,972,repeat('a',64),'v1','replay-pipeline',$1,'webhook','replay-qa',$1,'failed',0,'read',
					jsonb_build_object('execution_context',jsonb_build_object('at',now())),now())`, name)
			token := machineToken
			if !tc.machine {
				token = issueToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			}
			revoke := func() error {
				_, err := db.Exec(ctx, "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(token))
				return err
			}
			changeEnvelope := func() error {
				_, err := db.Exec(ctx, `UPDATE pipeline_webhook_deliveries SET encrypted_envelope=convert_to('changed','UTF8')
					WHERE receiver_id='replay-receiver' AND delivery_id=$1`, name)
				return err
			}
			var first, next atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "Bearer synthetic-replay-token", r.Header.Get("Authorization"))
				if r.URL.Path == "/first" {
					first.Add(1)
					assert.Equal(t, "1", r.URL.Query().Get("count"))
					if tc.name == "changed-before-follow-up" {
						assert.NoError(t, changeEnvelope())
					}
					http.Redirect(w, r, "/next", http.StatusFound)
					return
				}
				assert.Equal(t, "/next", r.URL.Path)
				next.Add(1)
				if tc.name == "revoked-during-response" {
					assert.NoError(t, revoke())
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"marker":"synthetic-isolated-replay-result"}`))
			}))
			t.Cleanup(server.Close)
			previous := http.DefaultTransport
			http.DefaultTransport = server.Client().Transport
			t.Cleanup(func() { http.DefaultTransport = previous })
			apply(t, `UPDATE data_sources SET config=jsonb_build_object('base_url',$1::text,'allow_private_hosts',true) WHERE id=$2`, server.URL, sourceID)

			request(t, http.MethodPost, path+name+"/replay", token, "{}", http.StatusOK)
			job := loadJob(t, name, 2, false)
			originalJobID := job.ID
			if tc.name == "allowed-retry-after-original-job-removal" {
				replayExecutor.execute = func(_ context.Context, run *slug.Slug, _ json.RawMessage) (*pipelinesvc.PipelineRunDetail, error) {
					kind := "data_source"
					return &pipelinesvc.PipelineRunDetail{
						Metadata: pipelinesvc.PipelineRunMetadata{RunSlug: run.String(), Status: "failed", PipelineVersionSpecHash: strings.Repeat("a", 64), FailureKind: &kind},
						Timeline: pipelinerun.RunTimeline{Failure: &pipelinerun.FailureContext{Kind: kind}},
					}, nil
				}
				err := work(ctx, job)
				replayExecutor.execute = nil
				require.NoError(t, err)
				apply(t, `UPDATE pipeline_runs SET timeline=jsonb_set(timeline,'{execution_context}',jsonb_build_object('at',now()))
					WHERE worker_job_id=$1`, originalJobID)
				apply(t, "DELETE FROM river_job WHERE id=$1", originalJobID)
				job = loadJob(t, name, 3, false)
			}
			apply(t, "UPDATE river_job SET state='running' WHERE id=$1", job.ID)
			done := make(chan error, 1)
			go func() { done <- work(ctx, job) }()
			select {
			case err := <-done:
				t.Fatalf("replay finished before isolated dispatch: %v", err)
			case <-ctx.Done():
				t.Fatal("replay did not dispatch")
			case id := <-dispatch:
				require.NoError(t, waitForFixtureExecution(ctx, db, id.String()))
				var kind, version string
				var replayJob int64
				require.NoError(t, db.QueryRow(ctx, `SELECT req.kind, run.pipeline_version_spec_hash, target.job_id
					FROM execution_requests req JOIN execution_pipeline_connector_targets target ON target.request_id=req.id
					JOIN pipeline_runs run ON run.id=target.run_id WHERE req.id=$1`, id).Scan(&kind, &version, &replayJob))
				require.Equal(t, "delegated_pipeline_connector", kind)
				require.Equal(t, strings.Repeat("a", 64), version)
				require.Equal(t, originalJobID, replayJob)
				switch tc.name {
				case "changed-envelope":
					require.NoError(t, changeEnvelope())
				case "changed-attempt":
					apply(t, `UPDATE river_job SET args=jsonb_set(args,'{run_attempt}','3') WHERE id=$1`, job.ID)
				case "expired-grant":
					require.NoError(t, revoke())
				case "lost-trigger-permission", "lost-pipeline-permission":
					role, resource, action := 971, "pipeline_triggers", "update"
					if tc.name == "lost-pipeline-permission" {
						role, resource, action = 972, "pipelines", "execute"
					}
					apply(t, "DELETE FROM role_permissions WHERE role_id=$1", role)
					t.Cleanup(func() {
						_, err := db.Exec(context.WithoutCancel(ctx), `INSERT INTO role_permissions (role_id,permission_id)
							SELECT $1,id FROM permissions WHERE (resource,action)=($2,$3)`, role, resource, action)
						require.NoError(t, err)
					})
				}
				_, err := isolated.Process(ctx, id)
				require.NoError(t, err)
				var encrypted []byte
				require.NoError(t, db.QueryRow(ctx, "SELECT result_ciphertext FROM execution_requests WHERE id=$1", id).Scan(&encrypted))
				raw, err := cipher.Decrypt(encrypted)
				require.NoError(t, err)
				var response struct {
					Code string `json:"error_code"`
				}
				require.NoError(t, json.Unmarshal(raw, &response))
				if strings.HasPrefix(tc.name, "allowed-") {
					require.Empty(t, response.Code)
				} else {
					require.Equal(t, "delegated_provider_authority_lost", response.Code)
				}
			}
			var status, runStatus, timeline string
			workErr := <-done
			require.NoError(t, db.QueryRow(ctx, `SELECT delivery.status,run.status,run.timeline::text
				FROM pipeline_webhook_deliveries delivery JOIN pipeline_runs run ON run.source_webhook_delivery_id=delivery.id
				WHERE delivery.receiver_id='replay-receiver' AND delivery.delivery_id=$1 AND run.worker_job_id=$2`, name, job.ID).Scan(&status, &runStatus, &timeline))
			if strings.HasPrefix(tc.name, "allowed-") {
				require.NoError(t, workErr)
				require.Equal(t, "succeeded", status, timeline)
				require.Equal(t, "succeeded", runStatus)
			} else {
				if tc.name == "changed-envelope" || tc.name == "changed-before-follow-up" {
					require.ErrorIs(t, workErr, authorization.ErrQueuedDelegationDenied)
				} else {
					require.ErrorIs(t, workErr, authorization.ErrQueuedAuthorityLost)
				}
				require.Equal(t, "rejected", status)
				require.Equal(t, "canceled", runStatus)
				require.NotContains(t, timeline, "synthetic-isolated-replay-result")
				var downstream int
				require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM pipeline_run_logical_closures
					WHERE project_environment_id=971 AND root_run_slug=$1`, name).Scan(&downstream))
				require.Zero(t, downstream)
			}
			require.Equal(t, tc.first, first.Load())
			require.Equal(t, tc.next, next.Load())
		})
	}
	t.Run("hubspot sink", func(t *testing.T) {
		checkHubSpotWebhookSink(t, db, stack, path, seedEvent, loadJob, work, request, issueToken, machineToken, dispatch, isolated)
	})
}
