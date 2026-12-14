package pipelinesvc

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/pipelineruns"
	pipelinesrepo "github.com/Braidplane/braidplane-core/postgres/pipelines"
)

func TestBackfillTimeSeries(t *testing.T) {
	t.Parallel()
	actor := model.UserEventActor("alice")
	kind := model.IncrementalCheckpointKindWatermark
	spec := &pipelinespec.Pipeline{Metadata: pipelinespec.Metadata{Slug: "sync"}, Steps: []pipelinespec.Step{
		{Slug: "read", Query: &pipelinespec.QueryRef{OperationType: pipelinespec.OperationTypeStripe, Incremental: &pipelinespec.IncrementalSourceContract{CheckpointKind: &kind, Field: "created"}}},
	}}
	deployment := &pipelinesrepo.PipelineDeployment{ID: 1, Revision: 7, PipelineSlug: "sync", EnvironmentSlug: "dev", CurrentVersionID: 42, CurrentVersionSpecHash: "hash"}
	runs := map[string]*pipelineruns.PipelineRun{}
	producer := &recordingPipelineRunProducer{}
	events := &fakePipelineEventRecorder{}
	repo := &fakeRunRepository{
		createRunFn: func(_ context.Context, _ postgres.DBTX, _, _, _ slug.Slug, p *pipelineruns.CreateRunParams) (*pipelineruns.PipelineRun, error) {
			if runs[p.RunSlug] != nil {
				return nil, errFakeRepositoryMethodNotUsed
			}
			row := &pipelineruns.PipelineRun{PipelineSlug: p.PipelineSlug, EnvironmentSlug: "dev", RunSlug: p.RunSlug, Status: p.Status, Timeline: p.Timeline, Incremental: p.Incremental, Source: p.Source}
			require.NoError(t, json.Unmarshal(p.IncrementalDiagnostics, &row.IncrementalDiagnostics))
			runs[p.RunSlug] = row
			return row, nil
		},
		findRunBySlugFn: func(_ context.Context, _ postgres.DBTX, org, project, env slug.Slug, run string) (*pipelineruns.PipelineRun, error) {
			require.Equal(t, []slug.Slug{"acme", "ops", "dev"}, []slug.Slug{org, project, env})
			if row := runs[run]; row != nil {
				return row, nil
			}
			return nil, pipelineruns.ErrRunNotFound
		},
	}
	svc := &service{
		runtime: &fakePipelineRuntime{}, proofLinks: newTestProofLinks(), admission: testAdmissionService(),
		txm: &recordingPipelineGitTxManager{}, runRepo: repo, executionClock: fixedClock{at: time.Unix(100, 0)},
		pipelineRunProducer: producer, eventProducer: eventtest.NewProducer(events),
		pipelineStore: &runtimeBoundaryPipelineStore{deployment: deployment, version: &pipelinesrepo.PipelineVersion{ID: 42, SpecHash: "hash", SpecJSONB: mustJSON(t, spec)}},
	}
	start := func(run *slug.Slug, window pipelinerun.IncrementalSourceWindow) error {
		_, err := svc.StartBackfill(t.Context(), "acme", "ops", "dev", "sync", run, nil, actor, testRunSource(actor), nil, map[slug.Slug]pipelinerun.IncrementalSourceWindow{"read": window})
		return err
	}
	first := slug.Slug("history")
	plan := &pipelinerun.BackfillTimeSeries{Start: "1970-01-01T00:00:00Z", End: "1970-01-01T00:00:25Z", WindowSeconds: 10}
	require.Error(t, start(nil, pipelinerun.IncrementalSourceWindow{TimeSeries: plan}))
	require.NoError(t, start(&first, pipelinerun.IncrementalSourceWindow{TimeSeries: plan}))
	check := func(index int, name, lower, upper string) {
		t.Helper()
		require.Equal(t, name, producer.args.RunSlug.String())
		var options pipelinerun.IncrementalRunOptions
		require.NoError(t, json.Unmarshal(mustJSON(t, producer.args.Incremental), &options))
		require.True(t, options.SkipCheckpointCommit)
		require.Equal(t, first, options.BackfillSeriesSlug)
		require.Equal(t, index, options.BackfillChunkIndex)
		require.Equal(t, 3, options.BackfillChunkCount)
		require.Equal(t, runs[name].IncrementalDiagnostics.TimeSeries, options.TimeSeries)
		require.JSONEq(t, `{"value":"1970-01-01T00:00:`+lower+`Z"}`, string(options.SourceWindows["read"].LowerBound))
		require.JSONEq(t, `{"value":"1970-01-01T00:00:`+upper+`Z"}`, string(options.SourceWindows["read"].UpperBound))
	}
	check(0, "history", "00", "10")
	after := pipelinerun.IncrementalSourceWindow{AfterRunSlug: first}
	require.Error(t, start(nil, after))
	runs["history"].Status = "succeeded"
	require.Error(t, start(nil, after))
	runs["history"].IncrementalDiagnostics.TimeSeries.SourcePin = "verified-source"
	deployment.Revision++
	require.Error(t, start(nil, after))
	deployment.Revision--
	require.Error(t, start(&first, after))
	require.NoError(t, start(nil, after))
	check(1, "history-part-2", "10", "20")
	require.Error(t, start(nil, after))
	runs["history-part-2"].Status = "failed"
	require.Error(t, start(nil, pipelinerun.IncrementalSourceWindow{AfterRunSlug: "history-part-2"}))
	recovery := *runs["history-part-2"]
	recovery.Status = "succeeded"
	recovery.RunSlug = "recovered"
	runs["recovered"] = &recovery
	require.NoError(t, start(nil, pipelinerun.IncrementalSourceWindow{AfterRunSlug: "recovered"}))
	check(2, "history-part-3", "20", "25")
	runs["history-part-3"].Status = "succeeded"
	require.Error(t, start(nil, pipelinerun.IncrementalSourceWindow{AfterRunSlug: "history-part-3"}))
	require.Len(t, events.calls, 3)
}

func TestSeriesRejectsInvalidRanges(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		end     string
		seconds int
	}{
		{"1970-01-01T00:00:00Z", 1},
		{"1970-01-01T00:00:02.0000000001Z", 1},
		{"1970-01-01T00:00:02+00:00", 1},
		{"1970-01-01T00:00:02Z", 0},
		{"1970-01-01T00:00:02Z", 2},
		{"1970-01-01T02:46:41Z", 1},
	} {
		_, err := seriesWindow(pipelinerun.BackfillTimeSeries{Start: "1970-01-01T00:00:00Z", End: tc.end, WindowSeconds: tc.seconds}, "history", 0)
		require.Error(t, err)
	}
}
