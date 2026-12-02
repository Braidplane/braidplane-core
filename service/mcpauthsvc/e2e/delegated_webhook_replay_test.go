package e2e

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	"github.com/Braidplane/braidplane-core/service/pipelineschedulesvc"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/pipelinewebhooksvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

type queuedWebhookExecutor struct {
	pipelinewebhooksvc.PipelineExecutor
	execute func(context.Context, *slug.Slug, json.RawMessage) (*pipelinesvc.PipelineRunDetail, error)
}

func (e *queuedWebhookExecutor) ExecuteVerifiedEvent(ctx context.Context, _, _, _, _ slug.Slug, run *slug.Slug, _ model.EventActor, _ pipelinerun.RunSourceSummary, _ map[string]any, input json.RawMessage) (*pipelinesvc.PipelineRunDetail, error) {
	return e.execute(ctx, run, input)
}

func (e *queuedWebhookExecutor) ExecuteVerifiedEventVersion(ctx context.Context, _, _, _, _ slug.Slug, _ string, run *slug.Slug, _ model.EventActor, _ pipelinerun.RunSourceSummary, _ map[string]any, input json.RawMessage) (*pipelinesvc.PipelineRunDetail, error) {
	return e.execute(ctx, run, input)
}

func checkQueuedWebhookReplay(t *testing.T, db *pgxpool.Pool, service *pipelinewebhooksvc.Service,
	executor *queuedWebhookExecutor, cipher crypto.CredentialCipher, scheduler *pipelineschedulesvc.Service,
	request func(*testing.T, string, string, string, string, int) string,
	issueToken func(*testing.T, slug.Slug, mcpauthsvc.ConsentDecision) mcpauthsvc.TokenPair,
	machineToken string,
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
	seed := func(t *testing.T, name string) {
		t.Helper()
		identity, err := json.Marshal([2]string{"replay-receiver", name})
		require.NoError(t, err)
		envelope, err := cipher.Seal(crypto.CredentialScope{
			Tenant: "first", Resource: string(identity), Purpose: "pipeline-webhook-envelope", SchemaVersion: 1,
		}, []byte(`{"event_input":{"value":"synthetic"},"runtime_input":{}}`))
		require.NoError(t, err)
		exec(t, `INSERT INTO pipeline_webhook_deliveries
            (organization_id,project_id,project_environment_id,pipeline_trigger_id,receiver_id,delivery_id,payload_digest,payload_size_bytes,
            key_version,trigger_revision,pipeline_slug,version_policy,run_slug,status,encrypted_envelope,envelope_expires_at,received_at,
            retry_enabled,retry_max_attempts,retry_backoff_strategy,retry_initial_delay_seconds,retry_max_delay_seconds,retryable_failure_kinds)
            VALUES (10,11,971,973,'replay-receiver',$1,repeat('a',64),1,1,1,'replay-pipeline','latest_deployed',$1,'failed',
                $2,now()+interval '1 hour',now(),true,3,'fixed',1,1,ARRAY['data_source'])`, name, envelope)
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
	for _, name := range []string{"allowed-retry", "revoked-retry", "expired-during-run", "finalize-allowed", "finalize-expired", "permission-lost", "tampered-job", "changed-envelope", "changed-during-run"} {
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
			require.Contains(t, request(t, http.MethodPost, replay, token, "{}", http.StatusOK), "queued")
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
			if name == "changed-envelope" {
				exec(t, `UPDATE pipeline_webhook_deliveries SET encrypted_envelope=convert_to('changed','UTF8')
                    WHERE receiver_id='replay-receiver' AND delivery_id=$1`, name)
			}
			err := worker.Work(t.Context(), job)
			if strings.HasSuffix(name, "-retry") {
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
			expectedCalls := map[string]int{"allowed-retry": 2, "revoked-retry": 1, "expired-during-run": 1, "changed-during-run": 1}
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
}
