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
	"github.com/Braidplane/braidplane-core/postgres/postgrescapture"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime/internal/capture"
)

type captureTestWriter struct {
	*incrementalCheckpointTestRunStore
	batch string
	fail  bool
}

func (s *captureTestWriter) PersistCapturedRun(_ context.Context, _, _, _ slug.Slug, _ *pipelinespec.Pipeline, r *pipelinerun.RunResult, d capture.Delivery) error {
	if !captureStepSucceeded(r.Timeline, d.Step, "") || !captureStepSucceeded(r.Timeline, "persist-users", captureOutcome(r, d)) {
		return errCaptureDelivery
	}
	s.batch = string(d.Batch.Data)
	if s.fail {
		return context.Canceled
	}
	return nil
}

type captureTestSink struct {
	calls int
	fail  bool
}

func (s *captureTestSink) Execute(_ context.Context, in *SinkRuntimeInput) error {
	s.calls++
	if s.fail {
		return context.Canceled
	}
	in.DeliveryOutcome = "confirmed"
	return nil
}

func TestRunnerCapture(t *testing.T) {
	for _, mode := range []string{"success", "empty snapshot", "idle", "deployment", "saved", "runtime.run.slug", "runtime.sink.replay_identity", "runtime.sink.idempotency_key", "wrong version", "wrong tenant", "ledger", "incremental", "retry", "retry slug", "pinned", "no authority", "sink failure", "terminal failure"} {
		t.Run(mode, func(t *testing.T) {
			store := &captureTestWriter{incrementalCheckpointTestRunStore: newIncrementalCheckpointTestRunStore(nil), fail: mode == "terminal failure"}
			sink := &captureTestSink{fail: mode == "sink failure"}
			var runtime SinkRuntime = sink
			if mode == "idle" || mode == "empty snapshot" {
				runtime = &sinkRuntime{}
			}
			runner, err := NewRunner(&incrementalCheckpointQueryExecutor{}, nil, store, incrementalCheckpointDataSourceService{}, runtime)
			require.NoError(t, err)
			scope := postgrescapture.Run{Org: "acme", Project: "default", Environment: "prod", Pipeline: "users-sync", Step: "fetch-users", Ref: "acme-postgres", Version: 42, Slug: "run-new"}
			reads := 0
			private := []byte("private checkpoint")
			req := RunRequest{OrgSlug: scope.Org, ProjectSlug: scope.Project, EnvironmentSlug: scope.Environment, RunSlug: scope.Slug, PipelineVersionID: scope.Version, Pipeline: incrementalCheckpointPipeline(), capture: &captureSource{run: scope, read: func(_ context.Context, bound postgrescapture.Run) (result.SQLResult, *capture.Delivery, error) {
				require.Equal(t, scope, bound)
				reads++
				if mode == "idle" {
					rows, _ := successfulSQLResult(0).SQL()
					return *rows, nil, nil
				}
				n := 1
				if mode == "empty snapshot" {
					n = 0
				}
				rows, _ := successfulSQLResult(n).SQL()
				return *rows, &capture.Delivery{Step: scope.Step, RunSlug: scope.Slug, Batch: capture.Batch{End: 20, Data: private}}, nil
			}}}
			target := req.Pipeline.Steps[1].Sink
			if mode != "saved" {
				target.OperationRef = ""
				target.OperationInline = map[string]any{"type": "postgres", "sql": "INSERT INTO dest SELECT id FROM input ON CONFLICT DO NOTHING"}
			}
			if mode != "incremental" {
				req.Pipeline.Steps[0].Query.Incremental = nil
			}
			if mode != "ledger" {
				req.Pipeline.Steps[1].Sink.IdempotencyClass = pipelinespec.SinkIdempotencyClassNaturallyIdempotent
			}
			ctx := providercall.WithCheck(t.Context(), func(context.Context) error { return nil })
			switch mode {
			case "deployment":
				deployment, targets := pinnedDeploymentRequest(t)
				require.NotEqual(t, targets[0].Reference, targets[0].DataSource)
				deployment.PipelineVersionID = scope.Version
				deployment.capture = req.capture
				deployment.capture.run = postgrescapture.Run{Org: deployment.OrgSlug, Project: deployment.ProjectSlug, Environment: deployment.EnvironmentSlug, Pipeline: "orders", Version: scope.Version, Slug: deployment.RunSlug, Step: targets[0].Step, Ref: targets[0].DataSource}
				req = deployment
			case "runtime.run.slug", "runtime.sink.idempotency_key", "runtime.sink.replay_identity":
				target.OperationInline["sql"] = "INSERT INTO dest SELECT {{" + mode + "}} FROM input ON CONFLICT DO NOTHING"
			case "wrong version":
				req.PipelineVersionID++
			case "wrong tenant":
				req.OrgSlug = "other"
			case "retry":
				req.Source.AttemptNumber = 2
			case "retry slug":
				previous := slug.Slug("previous")
				req.Source.RetryOfRunSlug = &previous
			case "pinned":
				req.pinnedResults = map[slug.Slug]*pipelinerun.StepResult{scope.Step: {}}
			case "no authority":
				ctx = t.Context()
			}
			out, err := runner.Run(ctx, req)
			require.Empty(t, store.checkpoints)
			switch mode {
			case "success", "terminal failure":
				if mode == "success" {
					require.NoError(t, err)
					require.Equal(t, "succeeded", out.Metadata.Status)
				} else {
					require.ErrorIs(t, err, context.Canceled)
					require.Nil(t, out)
				}
				require.Equal(t, 1, reads)
				require.Equal(t, 1, sink.calls)
				require.Equal(t, "private checkpoint", store.batch)
				require.Empty(t, store.persistedRuns)
				require.Equal(t, make([]byte, len(private)), private)
			case "empty snapshot":
				require.NoError(t, err)
				require.Equal(t, 1, reads)
				require.Equal(t, "private checkpoint", store.batch)
				require.Empty(t, store.persistedRuns)
				last := len(out.Timeline.Snapshots) - 1
				require.Equal(t, "skip_empty_input", out.Timeline.Snapshots[last].Input.SinkReplayDecision)
				require.False(t, captureStepSucceeded(out.Timeline, "persist-users", "confirmed"))
				out.Timeline.Snapshots[last].Input.SinkReplayDecision = ""
				require.False(t, captureStepSucceeded(out.Timeline, "persist-users", "no_op"))
			case "idle":
				require.NoError(t, err)
				require.Equal(t, 1, reads)
				require.Len(t, store.persistedRuns, 1)
				require.Equal(t, "no_op", out.Timeline.Snapshots[len(out.Timeline.Snapshots)-1].Input.SinkDeliveryOutcome)
				require.Empty(t, store.batch)
			case "sink failure":
				require.Error(t, err)
				require.Equal(t, 1, sink.calls)
				require.Empty(t, store.batch)
				require.Equal(t, make([]byte, len(private)), private)
			default:
				require.ErrorIs(t, err, errCaptureDelivery)
				require.Zero(t, reads)
				require.Zero(t, sink.calls)
			}
		})
	}
}
