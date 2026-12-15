package queriessvc

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/mongo"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
)

func TestMongoCaptureCheckpoint(t *testing.T) {
	t.Parallel()
	cp := &pipelinerun.IncrementalCheckpointInput{Lookup: pipelinerun.IncrementalCheckpointLookup{CheckpointKind: "cursor", OperationType: "mongodb", IncrementalCursor: "resume_token"}, LowerBound: json.RawMessage(`{"cursor":"previous"}`)}
	stmt := json.RawMessage(`{"operation":"collection_changes","collection":"items"}`)
	ctx, err := bindVersionCursor(t.Context(), cp, stmt)
	require.NoError(t, err)
	require.Equal(t, string(cp.LowerBound), mongo.CaptureWindowFromContext(ctx).Lower)
	params, err := withIncrementalParamValues(nil, cp)
	require.NoError(t, err)
	require.Empty(t, params)
	count := 0
	data := &result.MongoDBResult{OperationType: mongo.CollectionChangesOperation, ChangeCursor: "next", DocumentCount: &count}
	out := result.NewMongoDBResult(data, 0, nil)
	upper, err := observeMongoCapture(out, cp)
	require.NoError(t, err)
	require.JSONEq(t, `{"cursor":"next"}`, string(upper))
	cp.UpperBound = upper
	_, err = bindVersionCursor(t.Context(), cp, stmt)
	require.Error(t, err)
	data.ChangeCursor = "changed"
	_, err = observeMongoCapture(out, cp)
	require.Error(t, err)
	cp.UpperBound = nil
	cp.Lookup.OperationRef = "saved"
	_, err = bindVersionCursor(t.Context(), cp, stmt)
	require.Error(t, err)
	cp.Lookup.CheckpointKind = "watermark"
	ctx, err = bindVersionCursor(t.Context(), cp, stmt)
	require.NoError(t, err)
	require.Nil(t, mongo.CaptureWindowFromContext(ctx))
}
