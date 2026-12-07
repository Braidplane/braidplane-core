package e2e

import (
	"context"
	"encoding/json"
	"log/slog"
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
	"github.com/Braidplane/braidplane-core/pkg/queue"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
	"github.com/Braidplane/braidplane-core/postgres/pipelineruns"
	"github.com/Braidplane/braidplane-core/postgres/pipelinewebhooks"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	"github.com/Braidplane/braidplane-core/service/worker/producer"
)

func checkStandingWebhookWorkerLoss(t *testing.T, pool *pgxpool.Pool, parent pgx.Tx, target authorization.StandingWebhookTarget, jobID, runID int64, actor model.EventActor) {
	t.Helper()
	ctx := t.Context()
	tx, err := parent.Begin(ctx)
	require.NoError(t, err)
	defer func() { require.NoError(t, tx.Rollback(context.WithoutCancel(ctx))) }()
	_, err = tx.Exec(ctx, "UPDATE pipeline_runs SET started_at=now()-interval '30 minutes' WHERE id=$1", runID)
	require.NoError(t, err)
	query := dbgen.New(tx)
	find := func() (found, delegated bool) {
		t.Helper()
		rows, err := query.ListInterruptedPipelineRunsForSystem(ctx, postgres.ToTimestamptz(time.Now().Add(-time.Minute)))
		require.NoError(t, err)
		for _, row := range rows {
			if row.RunSlug == target.Run.String() {
				require.Equal(t, jobID, row.StandingWebhookJobID)
				return true, row.Delegated
			}
		}
		return false, false
	}

	found, _ := find()
	require.False(t, found, "a live standing worker owns its running attempt")
	_, err = tx.Exec(ctx, "UPDATE river_job SET state='discarded', finalized_at=now() WHERE id=$1", jobID)
	require.NoError(t, err)
	found, delegated := find()
	require.True(t, found)
	require.True(t, delegated, "an exact lost standing worker requires delegated cancellation")
	_, err = tx.Exec(ctx, "UPDATE river_job SET args=jsonb_set(args, '{delivery_id}', '\"other-delivery\"') WHERE id=$1", jobID)
	require.NoError(t, err)
	found, _ = find()
	require.False(t, found, "a mismatched standing job cannot become native recovery")
	_, err = tx.Exec(ctx, "UPDATE river_job SET queue='pipeline_schedule', args=jsonb_set(args, '{delivery_id}', to_jsonb($2::text)) WHERE id=$1", jobID, target.DeliveryID)
	require.NoError(t, err)
	found, _ = find()
	require.False(t, found, "a misrouted standing run cannot become native recovery")

	_, err = tx.Exec(ctx, "UPDATE river_job SET queue='pipeline_webhook_standing', args=jsonb_set(args, '{delivery_id}', to_jsonb($2::text)) WHERE id=$1", jobID, target.DeliveryID)
	require.NoError(t, err)
	t.Run("deleted pipeline keeps exact worker recovery evidence", func(t *testing.T) {
		ctx := t.Context()
		caseTx, err := tx.Begin(ctx)
		require.NoError(t, err)
		defer func() { require.NoError(t, caseTx.Rollback(context.WithoutCancel(ctx))) }()
		_, err = caseTx.Exec(ctx, `UPDATE pipeline_specs SET deleted_at=now()
WHERE (project_id, slug)=(SELECT project_id, pipeline_slug FROM pipeline_runs WHERE id=$1)`, runID)
		require.NoError(t, err)
		_, err = caseTx.Exec(ctx, `UPDATE pipeline_runs SET timeline=timeline || '{"revision":2}'::jsonb WHERE id=$1`, runID)
		require.NoError(t, err)
		pending, err := pipelineruns.New().ListInterruptedForSystem(ctx, caseTx, time.Now().Add(-time.Minute))
		require.NoError(t, err)
		require.Len(t, pending, 1)
		require.Equal(t, jobID, pending[0].StandingWebhookJobID)
		_, err = pipelineruns.New().FindRunBySlug(ctx, caseTx, target.Org, target.Project, target.Environment, target.Run.String())
		require.ErrorIs(t, err, pipelineruns.ErrRunNotFound)
		_, err = pipelineruns.FindRetainedStandingWebhookRun(ctx, caseTx, target.Org, target.Project, target.Environment, target.Run.String(), jobID+1)
		require.ErrorIs(t, err, pipelineruns.ErrRunNotFound)
		retained, err := pipelineruns.FindRetainedStandingWebhookRun(ctx, caseTx, target.Org, target.Project, target.Environment, target.Run.String(), jobID)
		require.NoError(t, err)
		var timeline pipelinerun.RunTimeline
		require.NoError(t, json.Unmarshal(retained.Timeline, &timeline))
		require.EqualValues(t, 2, timeline.Revision)
	})
	_, err = tx.Exec(ctx, "UPDATE pipeline_webhook_deliveries SET status='accepted' WHERE id=$1", target.DeliveryRecordID)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, `
UPDATE pipeline_runs SET status='canceled', ended_at=now(), timeline='{"failure":{"outcome_uncertain":true}}' WHERE id=$1
`, runID)
	require.NoError(t, err)
	var uncertain, excluded bool
	require.NoError(t, tx.QueryRow(ctx, "SELECT outcome_uncertain, excluded FROM pipeline_run_terminal_obligations WHERE project_environment_id=81200 AND attempt_run_slug=$1",
		target.Run.String()).Scan(&uncertain, &excluded))
	require.True(t, uncertain)
	require.True(t, excluded)
	pending, err := query.ListPendingRunFinalizationsForSystem(ctx)
	require.NoError(t, err)
	discovered := false
	for _, row := range pending {
		if row.ReceiverID == target.ReceiverID && row.DeliveryID == target.DeliveryID {
			require.True(t, row.StandingWebhook)
			require.False(t, row.DelegatedReplay)
			discovered = true
		}
	}
	require.True(t, discovered, "canceled uncertain standing attempts retain exact finalization")
	current, err := pipelinewebhooks.LockStandingFinalization(ctx, tx, target.Org, target.ReceiverID, target.DeliveryID, 1)
	require.NoError(t, err)
	require.True(t, current)

	target.FinalizeOnly = true
	_, err = authorization.CheckStandingWebhookRun(ctx, tx, target, jobID)
	require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
	require.ErrorIs(t, pipelinewebhooks.BindStandingFinalization(ctx, tx, target.Org, target.ReceiverID, target.DeliveryID, 1, jobID), pipelinewebhooks.ErrDeliveryNotFound)
	client, err := queue.NewEnqueueOnly(pool)
	require.NoError(t, err)
	finalization, err := producer.NewPipelineScheduleProducer(queue.NewEnqueuer(client))
	require.NoError(t, err)
	args := jobs.PipelineWebhookDeliveryArgs{
		Standing: true, FinalizeOnly: true, ReceiverID: target.ReceiverID, DeliveryID: target.DeliveryID, RunAttempt: 1,
	}
	queued, err := finalization.EnqueueRunFinalization(ctx, tx, args)
	require.NoError(t, err)
	finalizer := queued.ID
	_, err = tx.Exec(ctx, "UPDATE river_job SET state='running', attempt=1, attempted_at=now() WHERE id=$1", finalizer)
	require.NoError(t, err)
	current, err = pipelinewebhooks.LockStandingFinalization(ctx, tx, "other-standing", target.ReceiverID, target.DeliveryID, 1)
	require.NoError(t, err)
	require.False(t, current)
	require.ErrorIs(t, pipelinewebhooks.BindStandingFinalization(ctx, tx, "other-standing", target.ReceiverID, target.DeliveryID, 1, finalizer), pipelinewebhooks.ErrDeliveryNotFound)
	require.NoError(t, pipelinewebhooks.BindStandingFinalization(ctx, tx, target.Org, target.ReceiverID, target.DeliveryID, 1, finalizer))
	t.Run("active finalizer keeps its binding", func(t *testing.T) {
		ctx := t.Context()
		caseTx, err := tx.Begin(ctx)
		require.NoError(t, err)
		defer func() { require.NoError(t, caseTx.Rollback(context.WithoutCancel(ctx))) }()
		var replacement int64
		require.NoError(t, caseTx.QueryRow(ctx, `INSERT INTO river_job (kind,queue,args,state,attempt,max_attempts,attempted_at)
SELECT kind,queue,args,'running',1,1,now() FROM river_job WHERE id=$1 RETURNING id`, finalizer).Scan(&replacement))
		locked, err := pipelinewebhooks.LockStandingFinalization(ctx, caseTx, target.Org, target.ReceiverID, target.DeliveryID, 1)
		require.NoError(t, err)
		require.False(t, locked)
		require.ErrorIs(t, pipelinewebhooks.BindStandingFinalization(ctx, caseTx, target.Org, target.ReceiverID, target.DeliveryID, 1, replacement), pipelinewebhooks.ErrDeliveryNotFound)
		duplicate, err := finalization.EnqueueRunFinalization(ctx, caseTx, args)
		require.NoError(t, err)
		require.Equal(t, finalizer, duplicate.ID)
		_, err = caseTx.Exec(ctx, "UPDATE river_job SET state='completed', finalized_at=now() WHERE id=$1", finalizer)
		require.NoError(t, err)
		locked, err = pipelinewebhooks.LockStandingFinalization(ctx, caseTx, target.Org, target.ReceiverID, target.DeliveryID, 1)
		require.NoError(t, err)
		require.True(t, locked)
		requeued, err := finalization.EnqueueRunFinalization(ctx, caseTx, args)
		require.NoError(t, err)
		require.NotEqual(t, finalizer, requeued.ID)
		require.NoError(t, pipelinewebhooks.BindStandingFinalization(ctx, caseTx, target.Org, target.ReceiverID, target.DeliveryID, 1, requeued.ID))
	})
	_, err = authorization.CheckStandingWebhookRun(ctx, tx, target, finalizer)
	require.NoError(t, err)
	publication := authorization.WithStandingWebhookPublication(ctx, target, finalizer, actor)
	_, err = authorization.FindStandingWebhookDeployment(publication, tx, "fixture-version")
	require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)

	cipher, err := crypto.NewCredentialKeyring("fixture", map[string][]byte{"fixture": make([]byte, 32)}, nil)
	require.NoError(t, err)
	for _, tt := range []struct {
		name, reason                  string
		expired, disabled, deletedRun bool
	}{
		{name: "uncertain", reason: "provider_outcome_uncertain"},
		{name: "expired", reason: "execution_envelope_expired", expired: true},
		{name: "disabled", reason: "queued_authority_unavailable", disabled: true},
		{name: "pipeline_deleted_during_finalization", reason: "queued_authority_unavailable", deletedRun: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			caseTx, err := tx.Begin(ctx)
			require.NoError(t, err)
			defer func() { require.NoError(t, caseTx.Rollback(context.WithoutCancel(ctx))) }()
			if tt.expired {
				_, err := caseTx.Exec(ctx, "UPDATE pipeline_webhook_deliveries SET envelope_expires_at=now()-interval '1 minute' WHERE id=$1", target.DeliveryRecordID)
				require.NoError(t, err)
			}
			if tt.disabled {
				_, err := caseTx.Exec(ctx, "UPDATE environments SET deleted_at=now() WHERE id=81200")
				require.NoError(t, err)
			}
			if tt.expired || tt.disabled {
				_, err := caseTx.Exec(ctx, "UPDATE river_job SET state='discarded', finalized_at=now() WHERE id=$1", finalizer)
				require.NoError(t, err)
				pending, err := dbgen.New(caseTx).ListPendingRunFinalizationsForSystem(ctx)
				require.NoError(t, err)
				found := false
				for _, row := range pending {
					found = found || (row.ReceiverID == target.ReceiverID && row.DeliveryID == target.DeliveryID && row.StandingWebhook)
				}
				require.True(t, found)
				_, err = caseTx.Exec(ctx, "UPDATE river_job SET state='running', finalized_at=NULL WHERE id=$1", finalizer)
				require.NoError(t, err)
			}
			executor := standingWebhookExecutor{
				get: func(ctx context.Context, run string) (*pipelinesvc.PipelineRunDetail, error) {
					require.False(t, tt.expired || tt.disabled)
					require.Equal(t, target.Run.String(), run)
					require.True(t, authorization.HasQueuedPublication(ctx))
					connectorJob, replay, standing := authorization.QueuedConnectorJob(ctx)
					require.Zero(t, connectorJob)
					require.False(t, replay)
					require.False(t, standing)
					if tt.deletedRun {
						_, err := caseTx.Exec(ctx, `UPDATE pipeline_specs SET deleted_at=now()
WHERE (project_id, slug)=(SELECT project_id, pipeline_slug FROM pipeline_runs WHERE id=$1)`, runID)
						require.NoError(t, err)
						return nil, pipelinesvc.ErrPipelineRunNotFound
					}
					return &pipelinesvc.PipelineRunDetail{
						Metadata: pipelinesvc.PipelineRunMetadata{Status: "canceled"},
						Timeline: pipelinerun.RunTimeline{Failure: &pipelinerun.FailureContext{OutcomeUncertain: true}},
					}, nil
				},
				cancel: func(job int64, cause error) error {
					require.True(t, tt.expired || tt.disabled || tt.deletedRun)
					require.Equal(t, finalizer, job)
					require.ErrorIs(t, cause, authorization.ErrQueuedAuthorityLost)
					return nil
				},
			}
			service := newWebhookCatalog(t, testutil.FakeTransactionManager{Tx: caseTx}, unusedStandingWebhookProducer{}, executor, cipher)
			worker := consumer.NewPipelineWebhookDeliveryWorker(service, slog.New(slog.DiscardHandler))
			err = worker.Work(ctx, &river.Job[jobs.PipelineWebhookDeliveryArgs]{
				JobRow: &rivertype.JobRow{ID: finalizer, Queue: jobs.StandingWebhookDeliveryQueue},
				Args: jobs.PipelineWebhookDeliveryArgs{
					Standing: true, FinalizeOnly: true, ReceiverID: target.ReceiverID, DeliveryID: target.DeliveryID, RunAttempt: 1,
				},
			})
			if tt.disabled || tt.deletedRun {
				require.ErrorAs(t, err, new(*river.JobCancelError))
			} else {
				require.NoError(t, err)
			}
			var status, reason string
			var retained bool
			require.NoError(t, caseTx.QueryRow(ctx, "SELECT status, decision_reason, encrypted_envelope IS NOT NULL FROM pipeline_webhook_deliveries WHERE id=$1",
				target.DeliveryRecordID).Scan(&status, &reason, &retained))
			require.Equal(t, "rejected", status)
			require.Equal(t, tt.reason, reason)
			require.False(t, retained)
			current, err := pipelinewebhooks.LockStandingFinalization(ctx, caseTx, target.Org, target.ReceiverID, target.DeliveryID, 1)
			require.NoError(t, err)
			require.False(t, current, "a stale scheduler candidate skips a completed delivery")
		})
	}
}
