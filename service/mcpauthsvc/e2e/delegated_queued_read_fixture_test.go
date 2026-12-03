package e2e

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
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
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/pipelinewebhooksvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

func seedQueuedReadPipeline(t *testing.T, db *pgxpool.Pool, id int64, sourceType model.DataSourceType, name, source, operation, statement string) {
	t.Helper()
	pipelineSlug := "queued-" + name + "-read"
	environment := "queued-" + name + "-qa"
	_, err := db.Exec(t.Context(), `
INSERT INTO environments (id,organization_id,slug,name) VALUES ($1,10,$2,'Queued provider QA');
INSERT INTO project_environments (id,organization_id,project_id,environment_id) VALUES ($1,10,11,$1);
INSERT INTO pipeline_specs (id,project_id,slug,name,spec_jsonb,source_path,source_ref,last_applied_commit)
VALUES ($1,11,$3,'Queued provider read',
    jsonb_build_object('metadata',jsonb_build_object('slug',$3::text,'name','Queued provider read'),
        'steps',jsonb_set('[{"kind":"query","slug":"read","query":{"data_source_ref":"remote","operation_ref":"pipeline-read"}}]'::jsonb,
            '{0,query,operation_type}',to_jsonb($6::text))),
    'pipelines/' || $3::text || '.json','refs/heads/main',repeat('c',40));
INSERT INTO pipeline_versions (id,project_id,pipeline_slug,spec_jsonb,spec_hash)
    SELECT $1,project_id,slug,spec_jsonb,repeat('c',64) FROM pipeline_specs WHERE id=$1;
UPDATE pipeline_specs SET current_version_id=$1 WHERE id=$1;
INSERT INTO pipeline_references (id,project_id,slug,name,current_version_id) VALUES ($1,11,$3,'Queued provider read',$1);
INSERT INTO pipeline_deployments (id,project_id,project_environment_id,pipeline_slug,current_version_id,deployed_by_actor_type,deployed_by_actor_slug)
    VALUES ($1,11,$1,$3,$1,'user','member');
INSERT INTO data_source_refs (id,slug,name,data_source_type,required_capabilities,pipeline_spec_id)
    VALUES ($1,'remote','Remote source',$4,ARRAY['pipeline_source'],$1);
INSERT INTO data_source_bindings (project_environment_id,data_source_ref_id,data_source_id,organization_id,project_id,pipeline_spec_id)
    SELECT $1,$1,id,10,11,$1 FROM data_sources WHERE slug=$5 AND organization_id=10;
INSERT INTO queries (id,data_source_id,slug,name,data)
    SELECT $1,id,'pipeline-read','Read provider data',jsonb_build_object('statement',$7::text)
    FROM data_sources WHERE slug=$5 AND organization_id=10;
INSERT INTO roles (id,organization_id,name,slug) VALUES ($1,10,'Queued provider starter','starter-' || $3::text);
INSERT INTO permissions (resource,action) VALUES ('pipelines','execute') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT $1,id FROM permissions WHERE resource='pipelines' AND action='execute';
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
    VALUES (10,19,NULL,$1,'resource','pipelines',$1),(10,NULL,15,$1,'resource','pipelines',$1);`,
		pgx.QueryExecModeSimpleProtocol, id, environment, pipelineSlug, sourceType.String(), source, operation, statement)
	require.NoError(t, err)
}

const (
	queuedGitReadStatement = `{"type":"git","operation":"read","path":"sample.csv","format":"csv"}`
	replayGitReadStatement = `{"type":"git","operation":"read","path":"sample-{{count}}.csv","format":"csv"}`
)

type queuedPlainGitReads struct {
	replay queuedReadReplayFixture
	worker river.Worker[jobs.PipelineRunExecutionArgs]
	source string
}

func newQueuedPlainGitReads(t *testing.T, db *pgxpool.Pool, pipelines pipelinesvc.Service, webhooks *pipelinewebhooksvc.Service,
	cipher crypto.CredentialCipher, id int64, source string,
) queuedPlainGitReads {
	t.Helper()
	const read = `{"type":"git","operation":"read","path":"data.csv","format":"csv"}`
	seedQueuedReadPipeline(t, db, id, model.DataSourceTypeGit, source, source, "git", read)
	return queuedPlainGitReads{
		replay: newQueuedReadReplayFixture(t, db, webhooks, cipher, id, source, "git", read),
		worker: consumer.NewPipelineRunExecutionWorker(pipelines, slog.New(slog.DiscardHandler)), source: source,
	}
}

func (f queuedPlainGitReads) checkHandoff(ctx context.Context, id, mode, run string) (bool, error) {
	var bound bool
	err := f.replay.db.QueryRow(ctx, `SELECT EXISTS (
    SELECT 1 FROM execution_pipeline_connector_targets target
    JOIN pipeline_runs run ON (run.id,run.worker_job_id)=(target.run_id,target.job_id)
    JOIN data_sources source ON source.id=target.source_id
    JOIN credentials credential ON credential.id=source.credential_id
    WHERE target.request_id=$1 AND source.organization_id=10 AND source.slug=$2 AND run.project_environment_id=$3
        AND target.connection_revision=source.connection_test_revision AND target.credential_revision=credential.updated_at
        AND target.credential_id=source.credential_id)`, id, f.source, f.replay.id).Scan(&bound)
	if err != nil || !bound || mode != "replay" {
		return bound, err
	}
	return f.replay.checkHandoff(ctx, id, run)
}

func (f queuedPlainGitReads) run(t *testing.T, mode, run, token, wantStatus, marker, secret string,
	request func(*testing.T, string, string, string, string, int) string,
) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	db, queryID := f.replay.db, f.replay.id
	if mode == "replay" {
		queryID += 100
	}
	history := func() (total, matching int) {
		t.Helper()
		require.NoError(t, db.QueryRow(ctx, `SELECT count(*),count(*) FILTER (WHERE strpos(result::text,$2)>0)
            FROM query_executions WHERE query_id=$1`, queryID, marker).Scan(&total, &matching))
		return total, matching
	}
	before, matchedBefore := history()
	var wantErr error
	if wantStatus == "canceled" {
		wantErr = authorization.ErrQueuedAuthorityLost
	}
	var timeline string
	if mode == "replay" {
		job := f.replay.enqueue(t, run, token, false, request)
		require.NotContains(t, string(job.EncodedArgs), secret)
		timeline = f.replay.checkOutcome(t, job, f.replay.worker.Work(ctx, job), wantErr, wantStatus)
	} else {
		path := "/organizations/first/projects/visible/environments/queued-" + f.source + "-qa/pipelines/" + f.replay.pipeline + ":execute"
		request(t, http.MethodPost, path, token, `{"run_slug":"`+run+`"}`, http.StatusAccepted)
		job := &river.Job[jobs.PipelineRunExecutionArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
		require.NoError(t, db.QueryRow(ctx, `UPDATE river_job job SET state='running' FROM pipeline_runs run
            WHERE run.worker_job_id=job.id AND run.project_environment_id=$1 AND run.run_slug=$2 RETURNING job.id,job.args,job.queue`,
			f.replay.id, run).Scan(&job.ID, &job.EncodedArgs, &job.Queue))
		require.Equal(t, jobs.DelegatedPipelineRunQueue, job.Queue)
		require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
		require.NotContains(t, string(job.EncodedArgs), secret)
		workErr := f.worker.Work(ctx, job)
		var status string
		require.NoError(t, db.QueryRow(ctx, `SELECT status,timeline::text FROM pipeline_runs WHERE worker_job_id=$1`, job.ID).Scan(&status, &timeline))
		require.Equal(t, wantStatus, status, timeline)
		if wantErr == nil {
			require.NoError(t, workErr)
		} else {
			require.ErrorIs(t, workErr, wantErr, timeline)
		}
	}
	require.NotContains(t, timeline, secret)
	after, matchedAfter := history()
	if wantStatus == "succeeded" {
		require.Equal(t, before+1, after)
		require.Equal(t, matchedBefore+1, matchedAfter)
	} else {
		require.NotContains(t, timeline, marker)
		require.Equal(t, before, after)
	}
}

type queuedReadReplayFixture struct {
	db       *pgxpool.Pool
	cipher   crypto.CredentialCipher
	worker   river.Worker[jobs.PipelineWebhookDeliveryArgs]
	id       int64
	pipeline string
	path     string
	receiver string
}

func newQueuedReadReplayFixture(t *testing.T, db *pgxpool.Pool, service *pipelinewebhooksvc.Service, cipher crypto.CredentialCipher, id int64, provider, operation, statement string) queuedReadReplayFixture {
	t.Helper()
	fixture := queuedReadReplayFixture{
		db: db, cipher: cipher, id: id, worker: consumer.NewPipelineWebhookDeliveryWorker(service, slog.New(slog.DiscardHandler)),
		pipeline: "queued-" + provider + "-read", receiver: "replay-" + provider + "-receiver",
		path: "/organizations/first/projects/visible/environments/queued-" + provider + "-qa/pipeline-triggers/provider-replay/deliveries/",
	}
	_, err := db.Exec(t.Context(), `
INSERT INTO pipeline_versions (id,project_id,pipeline_slug,spec_jsonb,spec_hash)
    SELECT $1::bigint+100,project_id,slug,jsonb_set(spec_jsonb,'{steps}',jsonb_set(
        '[{"kind":"input","slug":"event","input":{"output_contract":{"name":"event-payload","representation":"json","root_shape":"object","fields":[{"name":"value","type":"string","required":true}]}}},
          {"kind":"transform","slug":"project","transform":{"inputs":{"input":"event"},"sql":"SELECT value FROM input WHERE value = ''synthetic''","output_kind":"rows",
            "input_contract":{"name":"event-payload","representation":"json","root_shape":"object","fields":[{"name":"value","type":"string","required":true}]},
            "output_contract":{"name":"projected-event","representation":"rows","fields":[{"name":"value","type":"string","required":true}]}}},
          {"kind":"query","slug":"read","query":{"data_source_ref":"remote","operation_ref":"replay-read","parameters":{"count":"$steps.project.row_count"}}}]'::jsonb,'{2,query,operation_type}',to_jsonb($4::text))),repeat('d',64)
    FROM pipeline_specs WHERE id=$1;
INSERT INTO queries (id,data_source_id,slug,name,data)
    SELECT $1::bigint+100,data_source_id,'replay-read','Replay provider data',jsonb_build_object('statement',$5::text)
    FROM queries WHERE id=$1;
INSERT INTO query_parameters (query_id,slug,name,data_type,is_required) VALUES ($1::bigint+100,'count','Count','integer',true);
INSERT INTO pipeline_triggers (id,project_id,project_environment_id,pipeline_id,pipeline_slug,slug,name,trigger_type,enabled,revision,
    version_policy,pinned_pipeline_version_id,receiver_id,webhook_verification_strategy,webhook_input_mappings,created_by_actor_type,updated_by_actor_type)
    VALUES ($1,11,$1,$1,$2,'provider-replay','Queued provider webhook','webhook',true,1,
        'pinned',$1::bigint+100,$3,'hmac_sha256','[]','system','system');
INSERT INTO roles (id,organization_id,name,slug) VALUES ($1::bigint+100,10,'Provider delivery replayer','replayer-' || $2::text);
INSERT INTO permissions (resource,action) VALUES ('pipeline_triggers','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT $1::bigint+100,id FROM permissions WHERE (resource,action)=('pipeline_triggers','update');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
    VALUES (10,19,NULL,$1::bigint+100,'resource','pipeline_triggers',$1),(10,NULL,15,$1::bigint+100,'resource','pipeline_triggers',$1);`,
		pgx.QueryExecModeSimpleProtocol, id, fixture.pipeline, fixture.receiver, operation, statement)
	require.NoError(t, err)
	return fixture
}

func (f queuedReadReplayFixture) enqueue(t *testing.T, name, token string, retry bool,
	request func(*testing.T, string, string, string, string, int) string,
) *river.Job[jobs.PipelineWebhookDeliveryArgs] {
	t.Helper()
	ctx := t.Context()
	identity, err := json.Marshal([2]string{f.receiver, name})
	require.NoError(t, err)
	envelope, err := f.cipher.Seal(crypto.CredentialScope{
		Tenant: "first", Resource: string(identity), Purpose: "pipeline-webhook-envelope", SchemaVersion: 1,
	}, []byte(`{"event_input":{"value":"synthetic"},"runtime_input":{}}`))
	require.NoError(t, err)
	_, err = f.db.Exec(ctx, `INSERT INTO pipeline_webhook_deliveries
    (organization_id,project_id,project_environment_id,pipeline_trigger_id,receiver_id,delivery_id,payload_digest,payload_size_bytes,
        key_version,trigger_revision,pipeline_slug,version_policy,pinned_version_hash,run_slug,status,encrypted_envelope,envelope_expires_at,received_at,
        retry_enabled,retry_max_attempts,retry_backoff_strategy,retry_initial_delay_seconds,retry_max_delay_seconds,retryable_failure_kinds)
    VALUES (10,11,$1,$1,$2,$3,repeat('a',64),1,1,1,$4,'pinned',repeat('d',64),$3,'failed',$5,now()+interval '1 hour',now(),$6,
        CASE WHEN $6 THEN 3 ELSE 1 END,CASE WHEN $6 THEN 'fixed' ELSE 'none' END,
        CASE WHEN $6 THEN 1 ELSE 0 END,CASE WHEN $6 THEN 1 ELSE 0 END,CASE WHEN $6 THEN ARRAY['data_source'] ELSE ARRAY[]::text[] END)`,
		f.id, f.receiver, name, f.pipeline, envelope, retry)
	require.NoError(t, err)
	_, err = f.db.Exec(ctx, `INSERT INTO pipeline_runs
    (project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,api_version,
        pipeline_slug,run_slug,source_type,source_environment_slug,source_root_run_slug,status,duration_ms,step_slug,timeline,ended_at)
    VALUES (11,$1,$1::bigint+100,repeat('d',64),'v1',$2,$3,'webhook',$4,$3,'failed',0,'read',
        jsonb_build_object('execution_context',jsonb_build_object('at',now())),now())`,
		f.id, f.pipeline, name, strings.TrimSuffix(f.pipeline, "-read")+"-qa")
	require.NoError(t, err)
	request(t, http.MethodPost, f.path+name+"/replay", token, "{}", http.StatusOK)
	job := &river.Job[jobs.PipelineWebhookDeliveryArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
	require.NoError(t, f.db.QueryRow(ctx, `UPDATE river_job SET state='running'
    WHERE kind='pipeline_webhook_delivery' AND args->>'receiver_id'=$1 AND args->>'delivery_id'=$2
        AND args->>'run_attempt'='2' RETURNING id,args,queue`, f.receiver, name).Scan(&job.ID, &job.EncodedArgs, &job.Queue))
	require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
	require.True(t, job.Args.Delegated)
	require.Equal(t, jobs.DelegatedWebhookReplayQueue, job.Queue)
	return job
}

func (f queuedReadReplayFixture) invalidateEnvelope(ctx context.Context, delivery string) error {
	_, err := f.db.Exec(ctx, `UPDATE pipeline_webhook_deliveries SET encrypted_envelope=convert_to('changed','UTF8')
    WHERE receiver_id=$1 AND delivery_id=$2`, f.receiver, delivery)
	return err
}

func (f queuedReadReplayFixture) dropTriggerPermission(t *testing.T, ctx context.Context) error {
	t.Helper()
	_, err := f.db.Exec(ctx, "DELETE FROM role_permissions WHERE role_id=$1", f.id+100)
	if err == nil {
		t.Cleanup(func() {
			_, err := f.db.Exec(context.WithoutCancel(ctx), `INSERT INTO role_permissions (role_id,permission_id)
                SELECT $1,id FROM permissions WHERE (resource,action)=('pipeline_triggers','update')`, f.id+100)
			assert.NoError(t, err)
		})
	}
	return err
}

func (f queuedReadReplayFixture) checkHandoff(ctx context.Context, requestID, delivery string) (bool, error) {
	var bound bool
	err := f.db.QueryRow(ctx, `SELECT EXISTS (
    SELECT 1 FROM execution_pipeline_connector_targets target
    JOIN queued_webhook_replay_provider_authorities replay ON replay.job_id=target.job_id
    JOIN pipeline_runs run ON run.id=target.run_id
    JOIN pipeline_webhook_deliveries delivery ON delivery.id=run.source_webhook_delivery_id
    WHERE target.request_id=$1 AND delivery.receiver_id=$2 AND delivery.delivery_id=$3
        AND delivery.delegated_replay_job_id=target.job_id AND run.project_environment_id=$4
        AND run.pipeline_version_spec_hash=delivery.pinned_version_hash AND run.pipeline_version_id=$4::bigint+100)`, requestID, f.receiver, delivery, f.id).Scan(&bound)
	return bound, err
}

func (f queuedReadReplayFixture) checkUncertainOutcome(t *testing.T, ctx context.Context, run string) {
	t.Helper()
	var decision string
	var retries int
	require.NoError(t, f.db.QueryRow(ctx, `SELECT delivery.decision_reason,(SELECT count(*) FROM river_job job
        WHERE job.kind='pipeline_webhook_delivery' AND job.args->>'receiver_id'=$1 AND job.args->>'delivery_id'=$2
            AND (job.args->>'run_attempt')::int > 2) FROM pipeline_webhook_deliveries delivery
        WHERE delivery.receiver_id=$1 AND delivery.delivery_id=$2`, f.receiver, run).Scan(&decision, &retries))
	require.Equal(t, "provider_outcome_uncertain", decision)
	require.Zero(t, retries)
}

func (f queuedReadReplayFixture) checkOutcome(t *testing.T, job *river.Job[jobs.PipelineWebhookDeliveryArgs], workErr, wantError error, runStatus string) string {
	t.Helper()
	ctx := t.Context()
	var deliveryStatus, actualRunStatus, timeline string
	require.NoError(t, f.db.QueryRow(ctx, `SELECT delivery.status,run.status,run.timeline::text
	FROM pipeline_webhook_deliveries delivery JOIN pipeline_runs run ON run.source_webhook_delivery_id=delivery.id
	WHERE delivery.receiver_id=$1 AND delivery.delivery_id=$2 AND run.worker_job_id=$3`,
		f.receiver, job.Args.DeliveryID, job.ID).Scan(&deliveryStatus, &actualRunStatus, &timeline))
	wantDelivery := runStatus
	if wantError != nil {
		require.ErrorIs(t, workErr, wantError, timeline)
		wantDelivery = "rejected"
		var downstream int
		require.NoError(t, f.db.QueryRow(ctx, `SELECT count(*) FROM pipeline_run_logical_closures
            WHERE project_environment_id=$1 AND root_run_slug=$2`, f.id, job.Args.DeliveryID).Scan(&downstream))
		require.Zero(t, downstream)
	} else {
		require.NoError(t, workErr)
	}
	require.Equal(t, wantDelivery, deliveryStatus, timeline)
	require.Equal(t, runStatus, actualRunStatus, timeline)
	return timeline
}
