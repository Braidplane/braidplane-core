package e2e

import (
	"context"
	"encoding/json"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/queue"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/executionrequests"
	"github.com/Braidplane/braidplane-core/postgres/pipelineruns"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc/connector"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/pipelinetriggersvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	"github.com/Braidplane/braidplane-core/service/worker/producer"
)

type artifactDrainStatus struct {
	gateClosed bool
	triggers   int
	snapshots  int
	attempts   int
	requests   int
	jobs       int
	drained    bool
}

func testArtifactDrain(
	t *testing.T, ctx context.Context, pool *pgxpool.Pool, txm postgres.TransactionManager,
	dispatcher *pipelinetriggersvc.CompletionDispatcher, runRepo pipelineruns.Repository, orgID, envID, sourceID int64,
	child, ordinary jobs.PipelineRunExecutionArgs, legacyRead executionbroker.FTPArtifactRequest,
) {
	t.Helper()
	statusSQL, err := os.ReadFile("../../../scripts/pipeline-artifact-drain-status.sql")
	require.NoError(t, err)
	readStatus := func() (artifactDrainStatus, error) {
		var s artifactDrainStatus
		err := pool.QueryRow(ctx, string(statusSQL)).Scan(
			&s.gateClosed, &s.triggers, &s.snapshots, &s.attempts, &s.requests, &s.jobs, &s.drained,
		)
		return s, err
	}
	status := func() artifactDrainStatus {
		t.Helper()
		s, err := readStatus()
		require.NoError(t, err)
		return s
	}
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	var providerCalls atomic.Int32
	broker, err := executionbroker.New(txm, cipher, executionbroker.NewPollerDispatcher(), 5*time.Second,
		func(context.Context, model.DataSourceType, []byte, []byte) (connector.Connector, error) {
			providerCalls.Add(1)
			return nil, xerror.Unexpected().Detail("closed artifact gate reached provider")
		}, nil, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, broker.Close()) })

	enqueuer, err := queue.NewEnqueueOnly(pool)
	require.NoError(t, err)
	const artifactQueue, ordinaryQueue = "artifact-drain", "artifact-drain-ordinary"
	queueChild, err := producer.NewPipelineRunProducerForQueue(queue.NewEnqueuer(enqueuer), runRepo, artifactQueue)
	require.NoError(t, err)
	queueOrdinary, err := producer.NewPipelineRunProducerForQueue(queue.NewEnqueuer(enqueuer), runRepo, ordinaryQueue)
	require.NoError(t, err)
	queueRequest, err := producer.NewExecutionDispatcher(queue.NewEnqueuer(enqueuer))
	require.NoError(t, err)

	legacyRead.ConsumerAttempt, legacyRead.CompletionSnapshotID = "", 0
	legacyRead.Limits.MaxFileBytes, legacyRead.Limits.MaxResponseBytes = 1024, 1024
	payload, err := json.Marshal(legacyRead)
	require.NoError(t, err)
	ciphertext, err := cipher.Encrypt(payload)
	require.NoError(t, err)
	read, publish := uuid.New(), uuid.New()
	require.NoError(t, txm.RunInTx(ctx, func(ctx context.Context, db postgres.DBTX) error {
		if _, err := queueChild.EnqueuePipelineRunExecution(ctx, db, child); err != nil {
			return err
		}
		if _, err := queueOrdinary.EnqueuePipelineRunExecution(ctx, db, ordinary); err != nil {
			return err
		}
		for kind, id := range map[string]uuid.UUID{"ftp_artifact_read": read, "ftp_artifact_publish": publish} {
			if _, err := db.Exec(ctx, `INSERT INTO execution_requests
                (id,organization_id,data_source_id,kind,state,request_ciphertext,deadline_at,expires_at,concurrency_limit)
                VALUES ($1,$2,$3,$4,'pending',$5,clock_timestamp()+interval '1 minute',clock_timestamp()+interval '1 hour',1)`,
				id, orgID, sourceID, kind, ciphertext); err != nil {
				return err
			}
			if err := queueRequest.Dispatch(ctx, db, id); err != nil {
				return err
			}
		}
		return nil
	}))
	require.Equal(t, artifactDrainStatus{triggers: 1, snapshots: 2, attempts: 1, requests: 2, jobs: 3}, status())

	_, err = pool.Exec(ctx, `UPDATE braidplane_admin.pipeline_artifact_activation SET enabled=false`)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `UPDATE pipeline_triggers SET enabled=false, revision=revision+1
        WHERE project_environment_id=$1 AND slug='handoff'`, envID)
	require.NoError(t, err)
	require.NoError(t, dispatcher.Dispatch(ctx))
	// Cancel a pending publication through the same lifecycle the broker uses.
	// Its queued delivery must still settle before the drain can pass.
	cancelled, err := executionrequests.New().Cancel(ctx, pool, publish)
	require.NoError(t, err)
	require.True(t, cancelled)
	require.Equal(t, artifactDrainStatus{gateClosed: true, snapshots: 1, attempts: 1, requests: 1, jobs: 3}, status())

	workers := river.NewWorkers()
	river.AddWorker(workers, consumer.NewPipelineRunExecutionWorker(dispatcher, nil))
	river.AddWorker(workers, consumer.NewExecutionRequestWorker(broker))
	host, err := queue.New(pool, &queue.Config{
		Workers: workers, Queues: map[string]river.QueueConfig{artifactQueue: {MaxWorkers: 1}, jobs.ExecutionQueue: {MaxWorkers: 1}},
	})
	require.NoError(t, err)
	require.NoError(t, host.Start(ctx))
	t.Cleanup(func() { require.NoError(t, host.Stop(context.WithoutCancel(ctx))) })
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		require.NoError(c, dispatcher.Dispatch(ctx))
		s, err := readStatus()
		require.NoError(c, err)
		require.Equal(c, artifactDrainStatus{gateClosed: true, drained: true}, s)
	}, 10*time.Second, 30*time.Millisecond)
	require.NoError(t, host.Stop(ctx))
	require.Zero(t, providerCalls.Load())

	startedCancellation := uuid.New()
	_, err = pool.Exec(ctx, `INSERT INTO execution_requests
        (id,organization_id,data_source_id,kind,state,request_ciphertext,started_at,completed_at,deadline_at,expires_at)
        VALUES ($1,$2,$3,'ftp_artifact_publish','cancelled',$4,clock_timestamp(),clock_timestamp(),
            clock_timestamp()+interval '1 minute',clock_timestamp()+interval '1 hour')`, startedCancellation, orgID, sourceID, ciphertext)
	require.NoError(t, err)
	require.Equal(t, artifactDrainStatus{gateClosed: true, requests: 1}, status(), "an unresolved started cancellation blocks even with no worker job")
	_, err = pool.Exec(ctx, `DELETE FROM execution_requests WHERE id=$1`, startedCancellation)
	require.NoError(t, err)
	require.Equal(t, artifactDrainStatus{gateClosed: true, drained: true}, status())

	var requestState, jobState string
	var response []byte
	require.NoError(t, pool.QueryRow(ctx, `SELECT state,result_ciphertext FROM execution_requests WHERE id=$1`, read).Scan(&requestState, &response))
	require.Equal(t, "failed", requestState)
	reason, err := cipher.Decrypt(response)
	require.NoError(t, err)
	require.JSONEq(t, `{"error_code":"artifact_binding_refused"}`, string(reason))
	require.NoError(t, pool.QueryRow(ctx, `SELECT state FROM river_job WHERE queue=$1 AND args->>'run_slug'=$2`, ordinaryQueue, ordinary.RunSlug).Scan(&jobState))
	require.Equal(t, "available", jobState)

	ordinaryHost, err := queue.New(pool, &queue.Config{Workers: workers, Queues: map[string]river.QueueConfig{ordinaryQueue: {MaxWorkers: 1}}})
	require.NoError(t, err)
	require.NoError(t, ordinaryHost.Start(ctx))
	t.Cleanup(func() { require.NoError(t, ordinaryHost.Stop(context.WithoutCancel(ctx))) })
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		var runState string
		require.NoError(c, pool.QueryRow(ctx, `SELECT status FROM pipeline_runs WHERE project_environment_id=$1 AND run_slug=$2`, envID, ordinary.RunSlug).Scan(&runState))
		require.Equal(c, "succeeded", runState)
	}, 10*time.Second, 30*time.Millisecond)
	require.NoError(t, ordinaryHost.Stop(ctx))

	// Scheduled intake records a worker job before it selects a run version.
	_, err = pool.Exec(ctx, `WITH queued AS (
        INSERT INTO river_job(kind,queue,max_attempts,args) VALUES('pipeline_schedule_fire_execution','artifact-drain',1,'{}')
        RETURNING id
    ) INSERT INTO pipeline_runs(project_id,project_environment_id,api_version,pipeline_slug,run_slug,
        source_environment_slug,status,duration_ms,step_slug,timeline,source_type,worker_job_id)
    SELECT r.project_id,r.project_environment_id,r.api_version,r.pipeline_slug,'artifact-unversioned',
        r.source_environment_slug,'queued',0,r.step_slug,'{}','schedule',queued.id
    FROM pipeline_runs r CROSS JOIN queued WHERE r.project_environment_id=$1 AND r.run_slug='drain-pending'`, envID)
	require.NoError(t, err)
	require.Equal(t, artifactDrainStatus{gateClosed: true, attempts: 1, jobs: 1}, status())
	_, err = pool.Exec(ctx, `UPDATE pipeline_runs SET status='failed',ended_at=clock_timestamp()
        WHERE project_environment_id=$1 AND run_slug='artifact-unversioned'`, envID)
	require.NoError(t, err)
	require.Equal(t, artifactDrainStatus{gateClosed: true, jobs: 1}, status(), "a remaining trigger job still blocks downgrade")
	_, err = pool.Exec(ctx, `DELETE FROM river_job WHERE id=(
        SELECT worker_job_id FROM pipeline_runs WHERE project_environment_id=$1 AND run_slug='artifact-unversioned')`, envID)
	require.NoError(t, err)
	require.Equal(t, artifactDrainStatus{gateClosed: true, drained: true}, status())

	// A pre-handoff trigger update drops the unknown nested object. Closure
	// still recognizes the pinned consumer spec and cannot enqueue it.
	_, err = pool.Exec(ctx, `UPDATE pipeline_triggers SET enabled=true, revision=revision+1,
        completion_config=completion_config-'artifact_handoff'
        WHERE project_environment_id=$1 AND slug='handoff'`, envID)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `INSERT INTO pipeline_runs (project_id,project_environment_id,pipeline_version_id,
        pipeline_version_spec_hash,api_version,pipeline_slug,run_slug,source_environment_slug,status,duration_ms,
        step_slug,timeline,source_type,source_root_run_slug,deployment_id,deployment_revision,deployment_resolution_digest)
        SELECT project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,api_version,
            pipeline_slug,'drain-legacy-edit',source_environment_slug,'running',0,step_slug,'{}','manual','drain-legacy-edit',
            deployment_id,deployment_revision,deployment_resolution_digest
        FROM pipeline_runs WHERE project_environment_id=$1 AND run_slug='drain-pending'`, envID)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `UPDATE pipeline_runs SET status='succeeded',ended_at=clock_timestamp()
        WHERE project_environment_id=$1 AND run_slug='drain-legacy-edit'`, envID)
	require.NoError(t, err)
	var snapshotState, snapshotReason string
	require.NoError(t, pool.QueryRow(ctx, `SELECT state,decision_reason FROM pipeline_completion_snapshots
        WHERE project_environment_id=$1 AND root_run_slug='drain-legacy-edit' AND child_run_slug IS NULL`, envID).Scan(&snapshotState, &snapshotReason))
	require.Equal(t, "refused", snapshotState)
	require.Equal(t, "artifact_disabled", snapshotReason)
	require.Equal(t, artifactDrainStatus{gateClosed: true, drained: true}, status())
	require.Zero(t, providerCalls.Load())
}
