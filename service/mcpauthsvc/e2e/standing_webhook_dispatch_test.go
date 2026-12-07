package e2e

import (
	"context"
	"encoding/json"
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/postgres/pipelineruns"
	"github.com/Braidplane/braidplane-core/postgres/pipelinewebhooks"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/pipelinewebhooksvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

type standingWebhookExecutor struct {
	pipelinewebhooksvc.PipelineExecutor
	begin  func() error
	run    func(context.Context, model.EventActor, pipelinerun.RunSourceSummary, json.RawMessage) (*pipelinesvc.PipelineRunDetail, error)
	cancel func(int64, error) error
	get    func(context.Context, string) (*pipelinesvc.PipelineRunDetail, error)
}

func (e standingWebhookExecutor) StartQueuedRun(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug, time.Time) error {
	return e.begin()
}

func (e standingWebhookExecutor) ExecuteVerifiedEvent(ctx context.Context, _, _, _, _ slug.Slug, _ *slug.Slug, actor model.EventActor, source pipelinerun.RunSourceSummary, _ map[string]any, input json.RawMessage) (*pipelinesvc.PipelineRunDetail, error) {
	return e.run(ctx, actor, source, input)
}

func (e standingWebhookExecutor) CancelRefusedReplayRun(_ context.Context, _, _, _, _ slug.Slug, jobID int64, cause error) error {
	return e.cancel(jobID, cause)
}

func (e standingWebhookExecutor) GetRun(ctx context.Context, _, _, _ slug.Slug, run string) (*pipelinesvc.PipelineRunDetail, error) {
	return e.get(ctx, run)
}

type unusedStandingWebhookProducer struct{ pipelinewebhooksvc.Producer }

func checkStandingWebhookDispatch(t *testing.T, parent pgx.Tx, target authorization.StandingWebhookTarget, jobID, runID int64, actor model.EventActor) {
	t.Helper()
	for _, name := range []string{"deliver", "refuse", "disabled", "expire", "mismatched expiry", "native cleanup", "terminal cleanup"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			tx, err := parent.Begin(ctx)
			require.NoError(t, err)
			defer func() { require.NoError(t, tx.Rollback(context.WithoutCancel(ctx))) }()
			cipher, err := crypto.NewCredentialKeyring("fixture", map[string][]byte{"fixture": make([]byte, 32)}, nil)
			require.NoError(t, err)
			identity, err := json.Marshal([2]string{target.ReceiverID, target.DeliveryID})
			require.NoError(t, err)
			envelope, err := cipher.Seal(crypto.CredentialScope{
				Tenant: target.Org.String(), Resource: string(identity), Purpose: "pipeline-webhook-envelope", SchemaVersion: 1,
			}, []byte(`{"event_input":{"fixture":true},"runtime_input":{}}`))
			require.NoError(t, err)
			_, err = tx.Exec(ctx, "UPDATE pipeline_webhook_deliveries SET status='accepted', encrypted_envelope=$2 WHERE id=$1", target.DeliveryRecordID, envelope)
			require.NoError(t, err)
			_, err = tx.Exec(ctx, "UPDATE pipeline_runs SET status='queued' WHERE id=$1", runID)
			require.NoError(t, err)
			if name == "refuse" {
				_, err = tx.Exec(ctx, "UPDATE environments SET protected=true WHERE id=81200")
				require.NoError(t, err)
			}
			if name == "disabled" {
				_, err = tx.Exec(ctx, "UPDATE environments SET deleted_at=now() WHERE id=81200")
				require.NoError(t, err)
			}
			if name == "expire" || name == "mismatched expiry" || name == "native cleanup" || name == "terminal cleanup" {
				_, err = tx.Exec(ctx, "UPDATE pipeline_webhook_deliveries SET envelope_expires_at=now()-interval '1 minute' WHERE id=$1", target.DeliveryRecordID)
				require.NoError(t, err)
				expired, err := pipelinewebhooks.ExpireOwnedStandingDelivery(ctx, tx, "other-standing", target.DeliveryRecordID, target.Attempt, time.Now())
				require.NoError(t, err)
				require.False(t, expired, "a different tenant cannot expire an owned delivery")
			}
			if name == "terminal cleanup" {
				_, err = tx.Exec(ctx, "UPDATE pipeline_webhook_deliveries SET status='failed', completed_at=now() WHERE id=$1", target.DeliveryRecordID)
				require.NoError(t, err)
			}

			var executed, refused bool
			executor := standingWebhookExecutor{
				begin: func() error {
					_, err := tx.Exec(ctx, "UPDATE pipeline_runs SET status='running' WHERE id=$1", runID)
					return err
				},
				run: func(ctx context.Context, current model.EventActor, source pipelinerun.RunSourceSummary, input json.RawMessage) (*pipelinesvc.PipelineRunDetail, error) {
					executed = true
					require.Equal(t, actor, current)
					require.Equal(t, actor.Type, source.ActorType)
					require.Equal(t, actor.Slug, source.ActorSlug)
					require.Equal(t, target.DeliveryRecordID, source.Webhook.DeliveryRecordID)
					require.JSONEq(t, `{"fixture":true}`, string(input))
					job, replay, standing := authorization.QueuedConnectorJob(ctx)
					require.Equal(t, jobID, job)
					require.False(t, replay)
					require.True(t, standing)
					_, err := tx.Exec(ctx, "UPDATE pipeline_runs SET status='succeeded', ended_at=now() WHERE id=$1", runID)
					return &pipelinesvc.PipelineRunDetail{Metadata: pipelinesvc.PipelineRunMetadata{Status: "succeeded"}}, err
				},
				cancel: func(job int64, cause error) error {
					refused = true
					require.Equal(t, jobID, job)
					require.ErrorIs(t, cause, authorization.ErrQueuedAuthorityLost)
					repo := pipelineruns.New()
					run, err := repo.FindRunBySlug(ctx, tx, target.Org, target.Project, target.Environment, target.Run.String())
					require.NoError(t, err)
					ended := time.Now().UTC()
					params := pipelineruns.CompleteRunParams{
						CancelOwnedWebhookJobID: jobID + 100000, PipelineSlug: target.Pipeline.String(), Status: "canceled",
						StartedAt: run.StartedAt, EndedAt: &ended, Timeline: run.Timeline,
					}
					if name == "disabled" {
						_, err := repo.CompleteRun(ctx, tx, target.Org, target.Project, target.Environment, target.Run.String(), &params)
						require.ErrorIs(t, err, pipelineruns.ErrRunNotFound)
					}
					params.CancelOwnedWebhookJobID = jobID
					_, err = repo.CompleteRun(ctx, tx, target.Org, target.Project, target.Environment, target.Run.String(), &params)
					return err
				},
			}
			service := newWebhookCatalog(t, testutil.FakeTransactionManager{Tx: tx}, unusedStandingWebhookProducer{}, executor, cipher)
			worker := consumer.NewPipelineWebhookDeliveryWorker(service, slog.New(slog.DiscardHandler))
			claimedJob := jobID
			if name == "mismatched expiry" {
				claimedJob += 100000
			}
			queueName := jobs.StandingWebhookDeliveryQueue
			args := jobs.PipelineWebhookDeliveryArgs{Standing: true, ReceiverID: target.ReceiverID, DeliveryID: target.DeliveryID, RunAttempt: 1}
			if name == "native cleanup" || name == "terminal cleanup" {
				queueName = jobs.PipelineScheduleQueue
				args.Standing, args.Cleanup = false, true
			}
			err = worker.Work(ctx, &river.Job[jobs.PipelineWebhookDeliveryArgs]{
				JobRow: &rivertype.JobRow{ID: claimedJob, Queue: queueName},
				Args:   args,
			})
			var status string
			var retained bool
			require.NoError(t, tx.QueryRow(ctx, "SELECT status, encrypted_envelope IS NOT NULL FROM pipeline_webhook_deliveries WHERE id=$1",
				target.DeliveryRecordID).Scan(&status, &retained))
			if name == "mismatched expiry" || name == "native cleanup" {
				require.NoError(t, err)
				require.Equal(t, "accepted", status)
				require.True(t, retained)
				require.False(t, executed)
				require.False(t, refused)
				return
			}
			require.False(t, retained)
			if name == "terminal cleanup" {
				require.NoError(t, err)
				require.Equal(t, "failed", status)
				require.False(t, executed)
				require.False(t, refused)
				return
			}
			if name == "refuse" || name == "disabled" {
				require.ErrorAs(t, err, new(*river.JobCancelError))
				require.Equal(t, "rejected", status)
				require.False(t, executed)
				require.True(t, refused)
				var runStatus string
				require.NoError(t, tx.QueryRow(ctx, "SELECT status FROM pipeline_runs WHERE id=$1", runID).Scan(&runStatus))
				require.Equal(t, "canceled", runStatus)
				return
			}
			if name == "expire" {
				require.NoError(t, err)
				require.Equal(t, "rejected", status)
				require.False(t, executed)
				require.True(t, refused)
				return
			}
			require.NoError(t, err)
			require.Equal(t, "succeeded", status)
			require.True(t, executed)
			require.False(t, refused)
		})
	}
}
