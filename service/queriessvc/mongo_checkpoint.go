package queriessvc

import (
	"context"
	"encoding/json"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/connector/mongo"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func mongoCapture(cp *pipelinerun.IncrementalCheckpointInput) bool {
	return cp != nil && cp.Lookup.OperationType == pipelinespec.OperationTypeMongoDB && cp.Lookup.CheckpointKind == "cursor"
}

func bindMongoCapture(ctx context.Context, cp *pipelinerun.IncrementalCheckpointInput, statement json.RawMessage) (context.Context, error) {
	_, ok := mongo.CaptureCollection(statement)
	if !ok || cp.Lookup.OperationRef != "" || cp.Lookup.IncrementalCursor != "resume_token" || cp.CurrentCheckpoint != nil && len(cp.LowerBound) == 0 || len(cp.UpperBound) > 0 && cp.Window == nil {
		return nil, xerror.SourceQueryInvalid().WithPublicDetail("Use resume_token with an inline MongoDB collection_changes read.")
	}
	return mongo.WithCaptureWindow(ctx, mongo.CaptureWindow{Lower: string(cp.LowerBound), Upper: string(cp.UpperBound)}), nil
}

func observeMongoCapture(out *result.ExecutionResult, cp *pipelinerun.IncrementalCheckpointInput) (json.RawMessage, error) {
	data, ok := out.MongoDB()
	if !ok || data == nil || data.OperationType != mongo.CollectionChangesOperation || data.ChangeCursor == "" || data.DocumentCount == nil || *data.DocumentCount != len(data.Documents) || cp.Lookup.IncrementalCursor != "resume_token" || len(cp.UpperBound) > 0 && connector.StringCursorBound(cp.UpperBound) != data.ChangeCursor {
		return nil, ErrInvalidInput.Detail("Expected a complete MongoDB change window")
	}
	return marshalIncrementalBound(map[string]any{"cursor": data.ChangeCursor})
}
