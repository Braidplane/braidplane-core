package pipelinesvc

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"time"

	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/pipelineruns"
	pipelinesrepo "github.com/Braidplane/braidplane-core/postgres/pipelines"
)

func invalidSeries(reason string) error {
	return xerror.InvalidInput(xerror.PipelineRun).Detail(reason).WithPublicDetail(reason)
}

// A continuation consumes a successful, immutable run. Two callers choosing
// the same predecessor compete for the same environment-scoped run slug.
func (s *service) backfillOptions(ctx context.Context, scope ExecutionScope, pipeline *pipelinespec.Pipeline, deployment *pipelinesrepo.PipelineDeployment, requested *slug.Slug, input map[string]any, windows map[slug.Slug]pipelinerun.IncrementalSourceWindow) (pipelinerun.IncrementalRunOptions, error) {
	options := pipelinerun.IncrementalRunOptions{SourceWindows: windows, SkipCheckpointCommit: true, BackfillChunkCount: 1}
	for step, w := range windows {
		if w.TimeSeries == nil && w.AfterRunSlug == "" {
			continue
		}
		if len(windows) != 1 || len(input) != 0 || len(w.LowerBound) != 0 || len(w.UpperBound) != 0 ||
			(w.TimeSeries != nil && w.AfterRunSlug != "") {
			return options, invalidSeries("Use time_series or after_run_slug alone for one source without runtime input.")
		}
		if !isStripeWatermark(pipeline, step) {
			return options, invalidSeries("Time series require a Stripe invoice source.")
		}
		pin := seriesDeployment(deployment)
		if w.TimeSeries != nil {
			if requested == nil || *requested == "" || len(*requested) > 88 {
				return options, invalidSeries("Start a series with a run_slug of at most 88 characters.")
			}
			plan := *w.TimeSeries
			plan.Source = step
			plan.SourcePin = ""
			plan.Deployment = pin
			return seriesWindow(plan, *requested, 0)
		}
		if requested != nil {
			return options, invalidSeries("Omit run_slug when continuing a series.")
		}
		previous, err := postgres.InRead(ctx, s.txm, func(ctx context.Context, db postgres.DBTX) (*pipelineruns.PipelineRun, error) {
			return s.runRepo.FindRunBySlug(ctx, db, scope.Org, scope.Project, scope.Environment, w.AfterRunSlug.String())
		})
		if err != nil {
			if xerror.Is(err, pipelineruns.ErrRunNotFound) {
				return options, ErrPipelineRunNotFound.With(err)
			}
			return options, xerror.Wrapf("load previous backfill window: %w", err)
		}
		return continueSeries(previous, scope.Pipeline, step, pin)
	}
	return options, nil
}

func isStripeWatermark(pipeline *pipelinespec.Pipeline, step slug.Slug) bool {
	for _, source := range pipeline.Steps {
		if source.Slug == step {
			return source.Query != nil && source.Query.OperationType == pipelinespec.OperationTypeStripe && source.Query.Incremental != nil && source.Query.Incremental.Field == "created"
		}
	}
	return false
}

func seriesDeployment(deployment *pipelinesrepo.PipelineDeployment) string {
	resolution := ""
	if deployment.CurrentResolutionDigest != nil {
		resolution = *deployment.CurrentResolutionDigest
	}
	identity := fmt.Sprintf("%d:%d:%d:%s:%s", deployment.ID, deployment.Revision,
		deployment.CurrentVersionID, deployment.CurrentVersionSpecHash, resolution)
	return fmt.Sprintf("%x", sha256.Sum256([]byte(identity)))
}

func continueSeries(previous *pipelineruns.PipelineRun, pipeline, step slug.Slug, pin string) (pipelinerun.IncrementalRunOptions, error) {
	var empty pipelinerun.IncrementalRunOptions
	plan := previous.IncrementalDiagnostics.TimeSeries
	summary := previous.Incremental
	series, err := slug.New(summary.BackfillSeriesSlug)
	if err != nil || previous.PipelineSlug != pipeline.String() || previous.Status != pipelineRunStatusSucceeded || summary.Mode != "backfill" ||
		plan == nil || plan.Source != step || plan.SourcePin == "" || plan.Deployment != pin ||
		summary.BackfillChunkIndex < 0 || summary.BackfillChunkIndex >= 10000 {
		return empty, invalidSeries("Continue from a successful run or recovery in the same series, source and deployment.")
	}
	next, err := seriesWindow(*plan, series, summary.BackfillChunkIndex+1)
	if err != nil {
		return empty, err
	}
	if next.BackfillChunkCount != summary.BackfillChunkCount {
		return empty, invalidSeries("The saved series length changed.")
	}
	return next, nil
}

func seriesWindow(plan pipelinerun.BackfillTimeSeries, series slug.Slug, index int) (pipelinerun.IncrementalRunOptions, error) {
	var empty pipelinerun.IncrementalRunOptions
	const layout = "2006-01-02T15:04:05Z"
	start, errStart := time.Parse(layout, plan.Start)
	end, errEnd := time.Parse(layout, plan.End)
	if errStart != nil || errEnd != nil || start.Format(layout) != plan.Start || end.Format(layout) != plan.End ||
		start.Unix() < 0 || !end.After(start) || plan.WindowSeconds < 1 || plan.WindowSeconds > 2147483647 {
		return empty, invalidSeries("Use increasing UTC timestamps in YYYY-MM-DDTHH:MM:SSZ form from 1970 onward and a positive window_seconds up to 2147483647.")
	}
	size := int64(plan.WindowSeconds)
	count := 1 + (end.Unix()-start.Unix()-1)/size
	if count < 2 || count > 10000 {
		return empty, invalidSeries("Choose a window size that gives 2 to 10000 windows.")
	}
	if index >= int(count) {
		return empty, invalidSeries("The last window in this series has already succeeded.")
	}
	lower := start.Unix() + int64(index)*size
	bound := func(seconds int64) json.RawMessage {
		return json.RawMessage(`{"value":"` + time.Unix(seconds, 0).UTC().Format(layout) + `"}`)
	}
	return pipelinerun.IncrementalRunOptions{
		BackfillSeriesSlug: series, BackfillChunkCount: int(count), BackfillChunkIndex: index,
		SkipCheckpointCommit: true, TimeSeries: &plan,
		SourceWindows: map[slug.Slug]pipelinerun.IncrementalSourceWindow{plan.Source: {LowerBound: bound(lower), UpperBound: bound(min(lower+size, end.Unix()))}},
	}, nil
}
