package e2e

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/clock"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/queue"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/credentials"
	"github.com/Braidplane/braidplane-core/postgres/pipelineruns"
	"github.com/Braidplane/braidplane-core/postgres/pipelinewebhooks"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/pipelinewebhooksvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

type standingWebhookIntakeFixture struct {
	pipelinewebhooksvc.PipelineExecutor
	tx       postgres.DBTX
	key      []byte
	keyReads int
}

type standingWebhookIntakeTransactions struct {
	testutil.FakeTransactionManager
	beforeTransaction func(int)
	calls             int
}

func (m *standingWebhookIntakeTransactions) RunInTx(ctx context.Context, fn func(context.Context, postgres.DBTX) error) error {
	m.calls++
	if m.beforeTransaction != nil {
		m.beforeTransaction(m.calls)
	}
	return m.FakeTransactionManager.RunInTx(ctx, fn)
}

func (f *standingWebhookIntakeFixture) ResolvePipelineWebhookSecret(context.Context, credentialssvc.ResolvePipelineWebhookSecretParams) ([]byte, error) {
	f.keyReads++
	return f.key, nil
}

func (f *standingWebhookIntakeFixture) EnqueuePipelineWebhookDelivery(ctx context.Context, tx postgres.DBTX, args jobs.PipelineWebhookDeliveryArgs) (queue.QueuedJob, error) {
	payload, err := json.Marshal(args)
	if err != nil {
		return queue.QueuedJob{}, err
	}
	queueName := jobs.PipelineScheduleQueue
	if args.Standing {
		queueName = jobs.StandingWebhookDeliveryQueue
	}
	job := queue.QueuedJob{Kind: args.Kind(), Queue: queueName}
	err = tx.QueryRow(ctx, "INSERT INTO river_job (kind,queue,args,max_attempts) VALUES ($1,$2,$3,1) RETURNING id",
		job.Kind, job.Queue, payload).Scan(&job.ID)
	return job, err
}

func (f *standingWebhookIntakeFixture) AcceptQueuedRun(ctx context.Context, org, project, env, pipeline, run slug.Slug, source pipelinerun.RunSourceSummary, at time.Time, job int64) error {
	_, err := pipelineruns.New().CreateRun(ctx, f.tx, org, project, env, &pipelineruns.CreateRunParams{
		WorkerJobID: &job, PipelineSlug: pipeline.String(), RunSlug: run.String(), Source: source,
		Status: "queued", StartedAt: at, Timeline: json.RawMessage(`{}`),
	})
	return err
}

func checkSignedStandingWebhookIntake(t *testing.T, parent pgx.Tx, target authorization.StandingWebhookTarget, actor model.EventActor) {
	t.Helper()
	ctx := t.Context()
	tx, err := parent.Begin(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, tx.Rollback(context.WithoutCancel(ctx))) }()
	_, err = tx.Exec(ctx, `
WITH credential AS (
    INSERT INTO credentials (organization_id,slug,kind,credential_type,status,encrypted_payload)
    VALUES (81200,'standing-intake-key','static_secret','pipeline_webhook','active','synthetic'::bytea) RETURNING id
)
INSERT INTO pipeline_webhook_secret_versions (organization_id,project_id,pipeline_trigger_id,credential_id,key_version)
SELECT 81200, trigger.project_id, trigger.id, credential.id, 1
FROM pipeline_triggers trigger CROSS JOIN credential WHERE trigger.receiver_id=$1
`, target.ReceiverID)
	require.NoError(t, err)
	owner := credentials.PipelineWebhookOwner{OrgSlug: target.Org, ProjectSlug: target.Project, EnvironmentSlug: target.Environment, TriggerSlug: target.Trigger}
	_, err = credentials.New().ResolvePipelineWebhookCredential(ctx, tx, owner, target.ReceiverID, target.Revision, 1)
	require.NoError(t, err)
	_, err = credentials.New().ResolvePipelineWebhookCredential(ctx, tx, owner, target.ReceiverID, target.Revision+1, 1)
	require.ErrorIs(t, err, credentials.ErrCredentialNotFound)
	_, err = credentials.New().ResolvePipelineWebhookCredential(ctx, tx, owner, target.ReceiverID+"-other", target.Revision, 1)
	require.ErrorIs(t, err, credentials.ErrCredentialNotFound)

	cipher, err := crypto.NewCredentialKeyring("fixture", map[string][]byte{"fixture": make([]byte, 32)}, nil)
	require.NoError(t, err)
	fixture := &standingWebhookIntakeFixture{tx: tx, key: []byte("synthetic signed intake key")}
	txm := &standingWebhookIntakeTransactions{FakeTransactionManager: testutil.FakeTransactionManager{Tx: tx}}
	svc, err := pipelinewebhooksvc.New(txm, pipelinewebhooks.New(),
		fixture, fixture, fixture, cipher, clock.New(), testutil.FakeRunSucceededNotifier{})
	require.NoError(t, err)

	request := pipelinewebhooksvc.AcceptRequest{
		ReceiverID: target.ReceiverID, DeliveryID: "standing-intake-fixture", KeyVersion: "1",
		Timestamp: strconv.FormatInt(time.Now().Unix(), 10),
	}
	sign := func(body string) {
		t.Helper()
		request.Body = []byte(body)
		mac := hmac.New(sha256.New, fixture.key)
		_, err := mac.Write([]byte(strings.Join([]string{"v1", request.KeyVersion, request.Timestamp, request.DeliveryID, body}, "\x00")))
		require.NoError(t, err)
		request.Signature = "v1=" + hex.EncodeToString(mac.Sum(nil))
	}
	sign(`{"fixture":true}`)
	request.Signature = "v1=" + strings.Repeat("0", 64)
	_, err = svc.Accept(ctx, request)
	require.ErrorIs(t, err, pipelinewebhooksvc.ErrVerificationFailed)
	var existing int
	require.NoError(t, tx.QueryRow(ctx, "SELECT count(*) FROM pipeline_webhook_deliveries WHERE receiver_id=$1 AND delivery_id=$2",
		request.ReceiverID, request.DeliveryID).Scan(&existing))
	require.Zero(t, existing)
	sign(`{"fixture":true}`)
	first, err := svc.Accept(ctx, request)
	require.NoError(t, err)
	require.False(t, first.Replay)
	duplicate, err := svc.Accept(ctx, request)
	require.NoError(t, err)
	require.True(t, duplicate.Replay)

	var gotActor model.EventActor
	var storedType, storedQueue string
	var duplicateCount int
	var encrypted bool
	require.NoError(t, tx.QueryRow(ctx, `
SELECT run.source_actor_type, run.source_actor_slug, job.queue, delivery.duplicate_count, delivery.encrypted_envelope IS NOT NULL
FROM pipeline_webhook_deliveries delivery
JOIN pipeline_runs run ON run.source_webhook_delivery_id=delivery.id
JOIN river_job job ON job.id=run.worker_job_id
WHERE delivery.receiver_id=$1 AND delivery.delivery_id=$2
`, request.ReceiverID, request.DeliveryID).Scan(&storedType, &gotActor.Slug, &storedQueue, &duplicateCount, &encrypted))
	require.Equal(t, actor.Type.String(), storedType)
	require.Equal(t, actor.Slug, gotActor.Slug)
	require.Equal(t, jobs.StandingWebhookDeliveryQueue, storedQueue)
	require.Equal(t, 1, duplicateCount)
	require.True(t, encrypted)

	for _, mutation := range []struct {
		deliveryID string
		body       string
		beforeTx   int
	}{
		{request.DeliveryID, `{"fixture":true}`, 2},
		{"stale-key-reject", `{`, 3},
		{"stale-key-accept", `{"fixture":true}`, 3},
	} {
		request.DeliveryID = mutation.deliveryID
		sign(mutation.body)
		txm.calls = 0
		txm.beforeTransaction = func(call int) {
			if call == mutation.beforeTx {
				_, err := tx.Exec(ctx, `
UPDATE pipeline_webhook_secret_versions s SET enabled=false, disabled_at=now()
FROM pipeline_triggers trigger WHERE trigger.id=s.pipeline_trigger_id AND trigger.receiver_id=$1 AND s.key_version=1
`, request.ReceiverID)
				require.NoError(t, err)
			}
		}
		_, err = svc.Accept(ctx, request)
		require.ErrorIs(t, err, pipelinewebhooksvc.ErrVerificationFailed, mutation.deliveryID)
		_, err = tx.Exec(ctx, `
UPDATE pipeline_webhook_secret_versions s SET enabled=true, disabled_at=NULL
FROM pipeline_triggers trigger WHERE trigger.id=s.pipeline_trigger_id AND trigger.receiver_id=$1 AND s.key_version=1
`, request.ReceiverID)
		require.NoError(t, err)
	}
	txm.beforeTransaction = nil
	require.NoError(t, tx.QueryRow(ctx, `
SELECT count(*), coalesce(sum(duplicate_count),0) FROM pipeline_webhook_deliveries
WHERE receiver_id=$1 AND delivery_id IN ('standing-intake-fixture','stale-key-reject','stale-key-accept')
`, request.ReceiverID).Scan(&existing, &duplicateCount))
	require.Equal(t, 1, existing)
	require.Equal(t, 1, duplicateCount)

	request.DeliveryID = "standing-intake-fixture"
	sign(`{"fixture":false}`)
	_, err = svc.Accept(ctx, request)
	require.ErrorIs(t, err, pipelinewebhooksvc.ErrDeliveryConflict)
	reads := fixture.keyReads
	protect := func(protected bool) {
		t.Helper()
		_, err := tx.Exec(ctx, `
UPDATE environments e SET protected=$2 FROM project_environments pe
JOIN pipeline_triggers trigger ON trigger.project_environment_id=pe.id
WHERE e.id=pe.environment_id AND e.organization_id=pe.organization_id AND trigger.receiver_id=$1
`, target.ReceiverID, protected)
		require.NoError(t, err)
	}
	sign(`{"fixture":true}`)
	protect(true)
	_, err = svc.Accept(ctx, request)
	require.ErrorIs(t, err, pipelinewebhooksvc.ErrVerificationFailed)
	require.Equal(t, reads, fixture.keyReads, "protected environments forbid webhook key access")
	protect(false)

	_, err = tx.Exec(ctx, `
DELETE FROM role_permissions rp USING permissions p
WHERE rp.permission_id=p.id AND rp.role_id=81200 AND (p.resource,p.action)=('pipelines','execute')
`)
	require.NoError(t, err)
	_, err = svc.Accept(ctx, request)
	require.ErrorIs(t, err, pipelinewebhooksvc.ErrVerificationFailed)
	require.Equal(t, reads, fixture.keyReads, "lost execution authority forbids webhook key access")
}

func checkStandingWebhookIntakeLocks(t *testing.T, pool *pgxpool.Pool, grantID int64) {
	t.Helper()
	ctx := t.Context()
	for _, fixture := range []struct {
		receiver, principal string
		user, machine       any
	}{
		{"lock-user", "member:81200", grantID, nil},
		{"lock-machine", "api_key:81200", nil, "standing-machine"},
	} {
		_, err := pool.Exec(ctx, `
WITH trigger AS (
    INSERT INTO pipeline_triggers (project_id, project_environment_id, pipeline_id, pipeline_slug, slug, name, trigger_type,
        enabled, revision, version_policy, receiver_id, webhook_verification_strategy, webhook_input_mappings, created_by_actor_type, updated_by_actor_type)
    VALUES (81200,81200,81200,'pipe',$1,$1,'webhook',true,1,'latest_deployed',$1,'hmac_sha256','[]','system','system') RETURNING id
), credential AS (
    INSERT INTO credentials (organization_id,slug,kind,credential_type,status,encrypted_payload)
    VALUES (81200,$1,'static_secret','pipeline_webhook','active','synthetic'::bytea) RETURNING id
), secret AS (
    INSERT INTO pipeline_webhook_secret_versions (organization_id,project_id,pipeline_trigger_id,credential_id,key_version)
    SELECT 81200,81200,trigger.id,credential.id,1 FROM trigger CROSS JOIN credential
)
INSERT INTO pipeline_trigger_delegations (pipeline_trigger_id,trigger_revision,operation,operation_scope_key,issuer,audience,user_grant_id,machine_client_id,principal_id)
SELECT id,1,'updatePipelineTrigger','fixture-scope','https://issuer.example.test','https://resource.example.test',$2,$3,$4 FROM trigger
`, fixture.receiver, fixture.user, fixture.machine, fixture.principal)
		require.NoError(t, err)
	}

	for _, fixture := range []struct {
		label, receiver, table, column, predicate string
	}{
		{
			"signing key version", "lock-user", "pipeline_webhook_secret_versions", "disabled_at",
			"pipeline_trigger_id=(SELECT id FROM pipeline_triggers WHERE receiver_id='lock-user') AND key_version=1",
		},
		{"user grant", "lock-user", "mcp_oauth_grants", "revoked_at", "member_id=81200"},
		{"machine registration", "lock-machine", "mcp_oauth_machine_clients", "revoked_at", "client_id='standing-machine'"},
		{"machine API key", "lock-machine", "api_keys", "revoked_at", "id=81200"},
	} {
		t.Run(fixture.label, func(t *testing.T) {
			ctx := t.Context()
			update := "UPDATE " + fixture.table + " SET " + fixture.column
			invalidate := update + "=now() WHERE " + fixture.predicate
			restore := update + "=NULL WHERE " + fixture.predicate
			if fixture.column == "disabled_at" {
				invalidate = update + "=now(), enabled=false WHERE " + fixture.predicate
				restore = update + "=NULL, enabled=true WHERE " + fixture.predicate
			}
			repo := pipelinewebhooks.New()
			receiver, err := repo.ResolveReceiver(ctx, pool, fixture.receiver)
			require.NoError(t, err)
			require.True(t, receiver.StandingDelegated)

			intake, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
			require.NoError(t, err)
			defer func() { _ = intake.Rollback(context.WithoutCancel(ctx)) }()
			require.NoError(t, repo.LockStandingIntakeReceiver(ctx, intake, fixture.receiver, receiver, 1))
			revoke, err := pool.Begin(ctx)
			require.NoError(t, err)
			defer func() { _ = revoke.Rollback(context.WithoutCancel(ctx)) }()
			_, err = revoke.Exec(ctx, "SET LOCAL lock_timeout='100ms'")
			require.NoError(t, err)
			_, err = revoke.Exec(ctx, invalidate)
			var lockError *pgconn.PgError
			require.ErrorAs(t, err, &lockError)
			require.Equal(t, "55P03", lockError.Code)
			require.NoError(t, revoke.Rollback(ctx))
			require.NoError(t, intake.Commit(ctx))

			stale, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
			require.NoError(t, err)
			defer func() { _ = stale.Rollback(context.WithoutCancel(ctx)) }()
			_, err = repo.ResolveReceiver(ctx, stale, fixture.receiver)
			require.NoError(t, err)
			changed, err := pool.Exec(ctx, invalidate)
			require.NoError(t, err)
			require.EqualValues(t, 1, changed.RowsAffected())
			t.Cleanup(func() {
				_, err := pool.Exec(context.WithoutCancel(ctx), restore)
				require.NoError(t, err)
			})

			var snapshotError *pgconn.PgError
			require.ErrorAs(t, repo.LockStandingIntakeReceiver(ctx, stale, fixture.receiver, receiver, 1), &snapshotError)
			require.Equal(t, "40001", snapshotError.Code)
			require.ErrorIs(t, repo.LockStandingIntakeReceiver(ctx, pool, fixture.receiver, receiver, 1), pipelinewebhooks.ErrReceiverNotFound)
		})
	}
}
