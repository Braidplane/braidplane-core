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
	svc, err := pipelinewebhooksvc.New(testutil.FakeTransactionManager{Tx: tx}, pipelinewebhooks.New(),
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
