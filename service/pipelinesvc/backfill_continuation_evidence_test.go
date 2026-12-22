package pipelinesvc

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	run "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/pipelineruns"
	"github.com/Braidplane/braidplane-core/postgres/pipelines"
)

func TestBackfillContinuationRequiresMatchingEvidence(t *testing.T) {
	t.Parallel()
	scope := ExecutionScope{Org: "org", Project: "ops", Environment: "dev", Pipeline: "sync"}
	pipeline := &spec.Pipeline{Steps: []spec.Step{{Slug: "read", Query: &spec.QueryRef{OperationType: spec.OperationTypeStripe, Incremental: &spec.IncrementalSourceContract{Field: "created"}}}}}
	deployment := &pipelines.PipelineDeployment{ID: 1, Revision: 3, CurrentResolutionDigest: new("original")}
	plan := &run.BackfillTimeSeries{Start: "1970-01-01T00:00:00Z", End: "1970-01-01T00:00:25Z", WindowSeconds: 10, Source: "read", SourcePin: "invoices", Deployment: seriesDeployment(deployment)}
	previous := &pipelineruns.PipelineRun{PipelineSlug: "sync", Status: "succeeded"}
	previous.Incremental.Mode = "backfill"
	previous.Incremental.BackfillSeriesSlug = "history"
	previous.Incremental.BackfillChunkCount = 3
	previous.IncrementalDiagnostics.TimeSeries = plan
	var lookupErr error
	reads := 0
	svc := service{txm: fakePipelineStoreTxManager{}, runRepo: &fakeRunRepository{findRunBySlugFn: func(_ context.Context, _ postgres.DBTX, org, project, env slug.Slug, attempt string) (*pipelineruns.PipelineRun, error) {
		reads++
		require.Equal(t, []slug.Slug{"org", "ops", "dev"}, []slug.Slug{org, project, env})
		require.Equal(t, "prior", attempt)
		if lookupErr != nil {
			return nil, lookupErr
		}
		return previous, nil
	}}}
	resume := func(step slug.Slug, series *run.BackfillTimeSeries) (run.IncrementalRunOptions, error) {
		return svc.backfillOptions(t.Context(), scope, pipeline, deployment, nil, nil, map[slug.Slug]run.IncrementalSourceWindow{step: {AfterRunSlug: "prior", TimeSeries: series}})
	}
	invalid := xerror.InvalidInput(xerror.PipelineRun)
	_, err := resume("read", plan)
	require.ErrorIs(t, err, invalid)
	_, err = resume("unknown", nil)
	require.ErrorIs(t, err, invalid)
	require.Zero(t, reads)
	lookupErr = pipelineruns.ErrRunNotFound
	_, err = resume("read", nil)
	require.ErrorIs(t, err, ErrPipelineRunNotFound)
	lookupErr = context.Canceled
	_, err = resume("read", nil)
	require.ErrorIs(t, err, context.Canceled)
	lookupErr = nil
	next, err := resume("read", nil)
	require.NoError(t, err)
	require.Equal(t, 1, next.BackfillChunkIndex)
	require.Equal(t, slug.Slug("history"), next.BackfillSeriesSlug)
	previous.Incremental.BackfillChunkCount = 4
	_, err = resume("read", nil)
	require.ErrorIs(t, err, invalid)
	previous.Incremental.BackfillChunkCount = 3
	deployment.CurrentResolutionDigest = new("rebound")
	_, err = resume("read", nil)
	require.ErrorIs(t, err, invalid)
}

func TestBackfillBoundKindsRejectAmbiguousWindows(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name         string
		kind         *model.IncrementalCheckpointKind
		lower, upper string
	}{
		{"unspecified", nil, `{"value":1}`, `{"value":2}`},
		{"unknown", new(model.IncrementalCheckpointKind), `{"value":1}`, `{"value":2}`},
		{"blank cursor", new(model.IncrementalCheckpointKindCursor), `{"cursor":"  "}`, `{"cursor":"end"}`},
		{"numeric cursor", new(model.IncrementalCheckpointKindCursor), `{"cursor":1}`, `{"cursor":"end"}`},
		{"mixed watermark", new(model.IncrementalCheckpointKindWatermark), `{"value":"1"}`, `{"value":2}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			contract := &spec.IncrementalSourceContract{CheckpointKind: tc.kind}
			pipeline := &spec.Pipeline{Steps: []spec.Step{{Slug: "read", Query: &spec.QueryRef{OperationType: "sql", Incremental: contract}}}}
			err := validateBackfillWindows(pipeline, map[slug.Slug]run.IncrementalSourceWindow{"read": {LowerBound: []byte(tc.lower), UpperBound: []byte(tc.upper)}})
			require.ErrorIs(t, err, xerror.InvalidInput(xerror.PipelineRun))
		})
	}
}
