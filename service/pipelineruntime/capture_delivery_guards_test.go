package pipelineruntime

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/postgres/postgrescapture"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime/internal/capture"
)

func TestCaptureDeliveryInterruptedReadRetainsClaimForCleanup(t *testing.T) {
	for _, mode := range []string{"before read", "during read", "read failure", "wrong run", "before commit"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(providercall.WithCheck(t.Context(), func(context.Context) error { return nil }))
			defer cancel()
			pending := &capture.Delivery{RunSlug: "run-new", Step: "fetch-users", Batch: capture.Batch{End: 20, Data: []byte("checkpoint")}}
			reads := 0
			source := &captureSource{run: postgrescapture.Run{Slug: pending.RunSlug, Step: pending.Step}, read: func(context.Context, postgrescapture.Run) (result.SQLResult, *capture.Delivery, error) {
				reads++
				switch mode {
				case "during read":
					cancel()
				case "read failure":
					return result.SQLResult{}, pending, context.DeadlineExceeded
				case "wrong run":
					pending.RunSlug = "other"
				}
				rows, _ := successfulSQLResult(1).SQL()
				return *rows, pending, nil
			}}
			attempt := &captureAttempt{}
			if mode == "before read" {
				cancel()
			}
			out, err := attempt.execute(ctx, source)
			if mode == "before read" {
				require.ErrorIs(t, err, context.Canceled)
				require.Nil(t, out)
				require.Zero(t, reads)
				require.Nil(t, attempt.pending)
				return
			}
			require.Equal(t, 1, reads)
			switch mode {
			case "before commit":
				require.NoError(t, err)
				require.NotNil(t, out)
				cancel()
				require.ErrorIs(t, attempt.commit(ctx, RunRequest{}, nil, nil), context.Canceled)
			case "wrong run":
				require.ErrorIs(t, err, errCaptureDelivery)
			case "read failure":
				require.ErrorIs(t, err, context.DeadlineExceeded)
			default:
				require.ErrorIs(t, err, context.Canceled)
			}
			if mode != "before commit" {
				require.Nil(t, out)
			}
			require.Same(t, pending, attempt.pending)
			require.Equal(t, "checkpoint", string(pending.Batch.Data))
			// The synthetic reader cannot release a real claim. Even failed cleanup must erase plaintext.
			require.Error(t, attempt.discard(ctx))
			require.Equal(t, make([]byte, len("checkpoint")), pending.Batch.Data)
		})
	}
}

func TestCaptureDeliveryRejectsInconsistentTerminalEvidence(t *testing.T) {
	for _, mode := range []string{"different project", "duplicate step", "wrong source", "source failed", "duplicate success", "invalid success", "unconfirmed sink", "non SQL no-op", "missing reader"} {
		t.Run(mode, func(t *testing.T) {
			pipeline := incrementalCheckpointPipeline()
			pipeline.Steps[0].Query.Incremental = nil
			pipeline.Steps[1].Sink.IdempotencyClass = pipelinespec.SinkIdempotencyClassNaturallyIdempotent
			delivery := capture.Delivery{RunSlug: "run-new", Step: "fetch-users"}
			run := &pipelinerun.RunResult{
				Metadata: pipelinerun.RunMetadata{
					RunSlug: delivery.RunSlug, PipelineVersionID: 1, Status: "succeeded",
					ProjectSlug: "default", EnvironmentSlug: "prod",
				},
				Timeline: pipelinerun.RunTimeline{
					RunSlug: delivery.RunSlug, PipelineSlug: pipeline.Metadata.Slug,
					ProjectSlug: "default", EnvironmentSlug: "prod", Status: "succeeded",
					Events: []pipelinerun.TimelineEvent{
						{Step: delivery.Step, Type: "step_succeeded", Status: "succeeded"},
						{Step: "persist-users", Type: "step_succeeded", Status: "succeeded"},
					},
					Snapshots: []pipelinerun.StepSnapshot{{
						Step: "persist-users", Kind: "sink",
						Input: pipelinerun.StepInputSnapshot{SinkDeliveryOutcome: "confirmed"},
					}},
				},
			}
			switch mode {
			case "different project":
				run.Metadata.ProjectSlug = "other"
			case "duplicate step":
				pipeline.Steps = append(pipeline.Steps, pipeline.Steps[0])
			case "wrong source":
				delivery.Step = "persist-users"
			case "source failed":
				run.Timeline.Events[0].Type = "step_failed"
			case "duplicate success":
				run.Timeline.Events = append(run.Timeline.Events, run.Timeline.Events[1])
			case "invalid success":
				run.Timeline.Events[1].Status = "failed"
			case "unconfirmed sink":
				run.Timeline.Snapshots[0].Input.SinkDeliveryOutcome = "unknown"
			case "non SQL no-op":
				pipeline.Steps[1].Sink.OperationType = "http"
				run.StepResults = map[slug.Slug]*pipelinerun.StepResult{delivery.Step: pipelinerun.NewStepResult(successfulSQLResult(0))}
				run.Timeline.Snapshots[0].Input = pipelinerun.StepInputSnapshot{SinkDeliveryOutcome: "no_op", SinkReplayDecision: "skip_empty_input"}
			}
			tx := &fakeTransactionManager{}
			store := &runStore{runWriter: &runWriter{txm: tx, clock: &testutil.FakeClock{}, runStorageSvc: &fakeRunStorageService{}, notifier: testutil.FakeRunSucceededNotifier{}}}
			err := store.PersistCapturedRun(t.Context(), "acme", "default", "prod", pipeline, run, delivery)
			if mode == "missing reader" {
				require.ErrorContains(t, err, "commit PostgreSQL capture")
				require.Equal(t, 1, tx.runInTxs)
				return
			}
			if mode == "duplicate step" {
				require.ErrorContains(t, err, "normalize capture pipeline")
			} else {
				require.ErrorIs(t, err, errCaptureDelivery)
			}
			require.Zero(t, tx.runInTxs)
		})
	}
}
