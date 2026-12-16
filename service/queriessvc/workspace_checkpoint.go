package queriessvc

import (
	"context"
	"encoding/json"

	"github.com/Braidplane/braidplane-core/connector/googleworkspace"
	workspace "github.com/Braidplane/braidplane-core/pkg/connector/googleworkspace"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func bindVersionCursor(ctx context.Context, cp *pipelinerun.IncrementalCheckpointInput, statement json.RawMessage) (context.Context, error) {
	if mongoCapture(cp) {
		return bindMongoCapture(ctx, cp, statement)
	}
	if cp == nil || cp.Lookup.OperationType != pipelinespec.OperationTypeGoogleWorkspace {
		if cp != nil && cp.Lookup.OperationType == pipelinespec.OperationTypeGit {
			return bindGitBranch(ctx, cp, statement)
		}
		return s3Inventory(ctx, cp, statement)
	}
	s, err := workspace.DecodeStatement(statement)
	if err != nil || !s.SupportsFileVersion() || cp.Lookup.OperationRef != "" || cp.Lookup.CheckpointKind != "cursor" || cp.Lookup.IncrementalCursor != "file_version" || cp.CurrentCheckpoint != nil && len(cp.LowerBound) == 0 || len(cp.UpperBound) > 0 && cp.Window == nil {
		return nil, xerror.SourceQueryInvalid().WithPublicDetail("Use file_version with an inline Workspace row read.")
	}
	cursor := ""
	if len(cp.LowerBound) > 0 {
		cursor = stringCursorBound(cp.LowerBound)
		if cursor == "" {
			return nil, xerror.SourceQueryInvalid().WithPublicDetail("The saved Workspace file version is invalid.")
		}
	}
	return googleworkspace.WithFileVersion(ctx, cursor), nil
}

func stringCursorBound(raw json.RawMessage) string {
	var fields map[string]string
	if json.Unmarshal(raw, &fields) != nil || len(fields) != 1 {
		return ""
	}
	return fields["cursor"]
}

func observeWorkspaceVersion(output *result.ExecutionResult, cp *pipelinerun.IncrementalCheckpointInput) (json.RawMessage, error) {
	if output.SourceCursor == "" || output.VendorType() != pipelinespec.OperationTypeGoogleWorkspace || cp.Lookup.CheckpointKind != "cursor" || cp.Lookup.IncrementalCursor != "file_version" {
		return nil, ErrInvalidInput.Detail("Expected a complete Workspace row read")
	}
	return fileVersionBound(cp.UpperBound, output.SourceCursor, "The selected file")
}

// A retained file read can be replayed only at the recorded version.
// Keep a malformed checkpoint distinct from a change at the provider.
func fileVersionBound(upper json.RawMessage, current, subject string) (json.RawMessage, error) {
	if len(upper) > 0 {
		expected := stringCursorBound(upper)
		if expected == "" {
			return nil, xerror.SourceQueryInvalid().Detail("Missing retained file cursor")
		}
		if expected != current {
			return nil, xerror.SourceQueryInvalid().With(ErrFileWindowChanged).WithPublicDetail(subject + " changed since this window was recorded. Start a new run from the last committed checkpoint.")
		}
	}
	return marshalIncrementalBound(map[string]any{"cursor": current})
}
