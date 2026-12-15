package queriessvc

import (
	"context"
	"encoding/json"

	"github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func bindGitBranch(ctx context.Context, cp *pipelinerun.IncrementalCheckpointInput, statement json.RawMessage) (context.Context, error) {
	if !git.SupportsBranchCursor(statement) || cp.Lookup.OperationRef != "" || cp.Lookup.IncrementalCursor != "branch_tip" || cp.Lookup.CheckpointKind != "cursor" || cp.CurrentCheckpoint != nil && len(cp.LowerBound) == 0 || len(cp.UpperBound) > 0 && cp.Window == nil {
		return nil, xerror.SourceQueryInvalid().WithPublicDetail("Use branch_tip with one inline Git CSV or JSON read.")
	}
	cursor := ""
	if len(cp.LowerBound) > 0 {
		cursor = stringCursorBound(cp.LowerBound)
		if cursor == "" {
			return nil, xerror.SourceQueryInvalid().Detail("Missing Git branch cursor")
		}
	}
	return git.WithBranchCursor(ctx, cursor), nil
}

func observeGitBranch(out *result.ExecutionResult, cp *pipelinerun.IncrementalCheckpointInput) (json.RawMessage, error) {
	file, ok := out.Git()
	if !ok || file == nil || file.Operation != "read" || file.BranchCursor == "" || file.RowCount != len(file.Rows) || cp.Lookup.IncrementalCursor != "branch_tip" || cp.Lookup.CheckpointKind != "cursor" {
		return nil, ErrInvalidInput.Detail("Expected a complete Git branch read")
	}
	if len(cp.UpperBound) > 0 && stringCursorBound(cp.UpperBound) != file.BranchCursor {
		return nil, xerror.SourceQueryInvalid().WithPublicDetail("The branch changed since this window was recorded. Start a new run from the last committed checkpoint.")
	}
	return marshalIncrementalBound(map[string]any{"cursor": file.BranchCursor})
}
