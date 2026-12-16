package pipelineruntime

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

type mongoCaptureSources struct {
	incrementalCheckpointDataSourceService
}

func (d mongoCaptureSources) FindBySlug(ctx context.Context, org, source slug.Slug) (*datasourcessvc.DataSource, error) {
	if source == "orders" {
		return &datasourcessvc.DataSource{Type: model.DataSourceTypeMongoDB, Schema: datasourcessvc.Schema[datasourcessvc.DocumentSchemaPayload]{SchemaTypeValue: datasourcessvc.SchemaTypeDocument, Type: "mongodb"}}, nil
	}
	return d.incrementalCheckpointDataSourceService.FindBySlug(ctx, org, source)
}

func TestMongoCaptureRecoveryGuidance(t *testing.T) {
	pipeline := incrementalCheckpointPipeline()
	pipeline.Steps = pipeline.Steps[:1]
	q := pipeline.Steps[0].Query
	q.DataSourceSlug = "orders"
	q.OperationType = pipelinespec.OperationTypeMongoDB
	q.OperationRef = ""
	q.OperationInline = map[string]any{"type": "mongodb", "operation": "collection_changes", "collection": "items"}
	q.Incremental = &pipelinespec.IncrementalSourceContract{CheckpointKind: incrementalCheckpointTestKind(model.IncrementalCheckpointKindCursor), Cursor: "resume_token"}
	q.OutputContract = nil
	source := &incrementalCheckpointQueryExecutor{executeInlineWithCheckpointFn: func(context.Context, slug.Slug, slug.Slug, map[string]any, map[string]any, *pipelinerun.IncrementalCheckpointInput) (*result.ExecutionResult, *pipelinerun.IncrementalCheckpointObservation, error) {
		return nil, nil, xerror.SourceQueryInvalid().WithPublicDetail("MongoDB can no longer resume this collection. Reconcile the destination before starting a new baseline.").Detail("synthetic-secret")
	}}
	store := newIncrementalCheckpointTestRunStore(nil)
	runner, err := NewRunner(source, nil, store, mongoCaptureSources{}, NewSinkRuntime(&fakeSinkQueryExecutor{}))
	require.NoError(t, err)
	_, err = runner.Run(t.Context(), RunRequest{OrgSlug: "acme", ProjectSlug: "default", EnvironmentSlug: "prod", PipelineVersionID: 42, RunSlug: "run-failed", Pipeline: pipeline})
	require.ErrorIs(t, err, xerror.SourceQueryInvalid())
	require.Len(t, store.persistedRuns, 1)
	failure := store.persistedRuns[0].Timeline.Failure
	require.NotNil(t, failure)
	require.Equal(t, pipelinerun.FailureReasonCodeSourceQueryInvalid, failure.ReasonCode)
	require.Equal(t, "MongoDB could not read changes from this collection.", failure.Error)
	require.Contains(t, failure.ActionHint, "new checkpoint")
	require.Contains(t, failure.ActionHint, "records deleted during the gap")
	require.Contains(t, failure.ActionHint, "Reconcile the destination")
	require.NotContains(t, failure.ActionHint, "query syntax")
	require.NotContains(t, failure.ActionHint+failure.Error, "synthetic-secret")
	require.Nil(t, store.current)
}
