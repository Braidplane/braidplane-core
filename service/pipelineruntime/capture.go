package pipelineruntime

import (
	"context"

	pipelinegraph "github.com/Braidplane/braidplane-core/pkg/pipeline/graph"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres/postgrescapture"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime/internal/capture"
)

var errCaptureDelivery = xerror.New(xerror.KindInvalidInput, "POSTGRES_CAPTURE_DELIVERY", "PostgreSQL capture requires a successful original run with confirmed delivery")

// PersistCapturedRun is a private extension of the runtime store. Only the
// terminal writer receives the claim and plaintext. Ordinary persistence,
// intermediate observations and replay never receive them.
func (s *runStore) PersistCapturedRun(ctx context.Context, org, project, environment slug.Slug, pipeline *pipelinespec.Pipeline, result *pipelinerun.RunResult, d capture.Delivery) error {
	if pipeline == nil || result == nil || d.RunSlug == "" || result.Metadata.RunSlug != d.RunSlug ||
		result.Timeline.RunSlug != d.RunSlug || result.Timeline.PipelineSlug != pipeline.Metadata.Slug ||
		result.Metadata.PipelineVersionID <= 0 || result.Metadata.Status != "succeeded" || result.Timeline.Status != "succeeded" ||
		result.Timeline.Failure != nil || result.Metadata.FailedStep != nil || result.Timeline.ReplayOfRunSlug != nil ||
		result.Metadata.ReplayOfRunSlug != nil || result.Metadata.ReplayFromStep != nil || len(result.IncrementalCheckpointTransitions) != 0 {
		return errCaptureDelivery
	}
	m, timeline := result.Metadata, result.Timeline
	if m.ProjectSlug != project || timeline.ProjectSlug != project || m.EnvironmentSlug != environment ||
		timeline.EnvironmentSlug != environment || m.Source.RetryOfRunSlug != nil || m.Source.AttemptNumber > 1 ||
		(m.Source.RootRunSlug != "" && m.Source.RootRunSlug.String() != d.RunSlug) ||
		(m.Incremental.Mode != "" && m.Incremental.Mode != "full") || m.Incremental.BackfillSeriesSlug != "" {
		return errCaptureDelivery
	}
	graph, err := pipelinegraph.Normalize(pipeline)
	if err != nil {
		return xerror.Wrapf("normalize capture pipeline: %w", err)
	}
	source, ok := graph.Step(d.Step)
	if !ok || source.Query == nil || source.Query.Incremental != nil || source.Query.OperationType != pipelinespec.OperationTypeSQL {
		return errCaptureDelivery
	}
	sinks := dependentSinkSteps(graph, d.Step)
	if len(sinks) == 0 || !captureStepSucceeded(result.Timeline, d.Step, "") {
		return errCaptureDelivery
	}
	outcome := captureOutcome(result, d)
	for _, name := range sinks {
		step, _ := graph.Step(name)
		if outcome == "no_op" && (step.Sink.OperationType != pipelinespec.OperationTypeSQL || step.Sink.Input == nil || step.Sink.Input.FromStep != d.Step) {
			return errCaptureDelivery
		}
		// A new run can repeat a write after a failed terminal commit.
		// Per-run ledger keys alone cannot deduplicate that second run.
		if sinkIdempotencyClassForStep(step) != pipelinespec.SinkIdempotencyClassNaturallyIdempotent ||
			workerLossSinkRefusal(step) != "" || !captureStepSucceeded(result.Timeline, name, outcome) {
			return errCaptureDelivery
		}
	}
	run := postgrescapture.Run{
		Org: org, Project: project, Environment: environment, Pipeline: pipeline.Metadata.Slug,
		Step: d.Step, Ref: source.Query.DataSourceSlug, Version: result.Metadata.PipelineVersionID, Slug: d.RunSlug,
	}
	return s.runWriter.persist(ctx, org, project, environment, pipeline, result, func(ctx context.Context) error { return d.Commit(ctx, run) })
}

// A no-op can establish the initial position only when the source
// actually returned an empty SQL snapshot. Delivery.Commit verifies
// the claim and rejects a missing reader.
func captureOutcome(r *pipelinerun.RunResult, d capture.Delivery) string {
	if d.Reader.End() == 0 {
		if rows, ok := r.StepResults[d.Step].SQL(); ok && rows != nil && rows.RowCount == 0 && len(rows.Rows) == 0 {
			return "no_op"
		}
	}
	return "confirmed"
}

func captureStepSucceeded(t pipelinerun.RunTimeline, step slug.Slug, outcome string) bool {
	success := false
	for _, event := range t.Events {
		if event.Step != step {
			continue
		}
		switch event.Type {
		case "step_failed":
			return false
		case "step_succeeded":
			if success || event.Status != "succeeded" {
				return false
			}
			success = true
		}
	}
	if !success || outcome == "" {
		return success
	}
	found := false
	for _, snapshot := range t.Snapshots {
		if snapshot.Step != step {
			continue
		}
		if found || snapshot.Kind != "sink" || snapshot.Input.SinkDeliveryOutcome != outcome ||
			outcome == "no_op" && snapshot.Input.SinkReplayDecision != "skip_empty_input" {
			return false
		}
		found = true
	}
	return found
}
