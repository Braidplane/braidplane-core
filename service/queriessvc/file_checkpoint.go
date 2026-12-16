package queriessvc

import (
	"context"
	"encoding/json"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func bindVersionCursor(ctx context.Context, cp *pipelinerun.IncrementalCheckpointInput, statement json.RawMessage) (context.Context, error) {
	if cp == nil {
		return ctx, nil
	}
	if mongoCapture(cp) {
		return bindMongoCapture(ctx, cp, statement)
	}
	cursor, ok := connector.FileCursorFor(cp.Lookup.OperationType)
	if !ok {
		return ctx, nil
	}
	if cp.Lookup.OperationRef != "" || cp.Lookup.CheckpointKind != "cursor" || cp.Lookup.IncrementalCursor != cursor.Name ||
		cp.CurrentCheckpoint != nil && len(cp.LowerBound) == 0 || len(cp.UpperBound) > 0 && cp.Window == nil {
		return nil, xerror.SourceQueryInvalid().WithPublicDetail(cursor.Usage)
	}
	return cursor.Bind(ctx, statement, cp.LowerBound)
}

func observeFileVersion(cursor connector.FileCursor, out *result.ExecutionResult, cp *pipelinerun.IncrementalCheckpointInput) (json.RawMessage, error) {
	if cp.Lookup.CheckpointKind != "cursor" || cp.Lookup.IncrementalCursor != cursor.Name {
		return nil, ErrInvalidInput.Detail("Expected a matching file cursor")
	}
	current, err := cursor.Version(out)
	if err != nil {
		return nil, err
	}
	return fileVersionBound(cp.UpperBound, current, cursor.Subject)
}

// A retained file read can be replayed only at the recorded version.
// Keep a malformed checkpoint distinct from a change at the provider.
func fileVersionBound(upper json.RawMessage, current, subject string) (json.RawMessage, error) {
	if len(upper) > 0 {
		expected := connector.StringCursorBound(upper)
		if expected == "" {
			return nil, xerror.SourceQueryInvalid().Detail("Missing retained file cursor")
		}
		if expected != current {
			return nil, xerror.SourceQueryInvalid().With(ErrFileWindowChanged).WithPublicDetail(subject + " changed since this window was recorded. Start a new run from the last committed checkpoint.")
		}
	}
	return marshalIncrementalBound(map[string]any{"cursor": current})
}
