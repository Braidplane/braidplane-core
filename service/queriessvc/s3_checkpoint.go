package queriessvc

import (
	"context"
	"encoding/json"

	"github.com/Braidplane/braidplane-core/connector/s3"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func s3Inventory(ctx context.Context, cp *pipelinerun.IncrementalCheckpointInput, statement json.RawMessage) (context.Context, error) {
	if cp == nil || cp.Lookup.OperationType != pipelinespec.OperationTypeS3 {
		return ctx, nil
	}
	if cp.Lookup.OperationRef != "" || cp.Lookup.CheckpointKind != "cursor" || cp.Lookup.IncrementalCursor != "versions" || !s3.IsVersionChanges(statement) || cp.CurrentCheckpoint != nil && len(cp.LowerBound) == 0 || len(cp.UpperBound) > 0 && cp.Window == nil {
		return nil, xerror.SourceQueryInvalid().WithPublicDetail("Use inline S3 version_changes with cursor versions.")
	}
	return s3.WithVersionCheckpoint(ctx, cp.LowerBound), nil
}

func observeS3Inventory(output *result.ExecutionResult, cp *pipelinerun.IncrementalCheckpointInput) (json.RawMessage, error) {
	file, ok := output.S3()
	if !ok || file == nil || file.Operation != s3.VersionChanges || file.VersionCursor == "" || file.RowCount != len(file.Rows) || cp.Lookup.CheckpointKind != "cursor" || cp.Lookup.IncrementalCursor != "versions" {
		return nil, ErrInvalidInput.Detail("Expected a complete S3 inventory")
	}
	return fileVersionBound(cp.UpperBound, file.VersionCursor, "The S3 inventory")
}
