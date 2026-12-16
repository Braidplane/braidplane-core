package connector

import (
	"context"
	"encoding/json"

	"github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/connector/googleworkspace"
	"github.com/Braidplane/braidplane-core/connector/s3"
	"github.com/Braidplane/braidplane-core/pkg/connector/catalog"
	workspace "github.com/Braidplane/braidplane-core/pkg/connector/googleworkspace"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

const (
	workspaceFileVersion = "file_version"
	gitBranchTip         = "branch_tip"
	s3Versions           = "versions"
)

// FileCursor describes an inline read whose result identifies a file version.
type FileCursor struct {
	Name, Usage, Subject string
}

// FileCursorFor returns the cursor expected by a versioned file operation.
func FileCursorFor(operation string) (FileCursor, bool) {
	switch operation {
	case catalog.OperationTypeGoogleWorkspace:
		return FileCursor{workspaceFileVersion, "Use file_version with an inline Workspace row read.", "The selected file"}, true
	case catalog.OperationTypeGit:
		return FileCursor{gitBranchTip, "Use branch_tip with one inline Git CSV or JSON read.", "The branch"}, true
	case catalog.OperationTypeS3:
		return FileCursor{s3Versions, "Use inline S3 version_changes with cursor versions.", "The S3 inventory"}, true
	default:
		return FileCursor{}, false
	}
}

// Bind checks the statement before attaching the previous cursor to the read.
func (c FileCursor) Bind(ctx context.Context, statement, lower json.RawMessage) (context.Context, error) {
	switch c.Name {
	case workspaceFileVersion:
		s, err := workspace.DecodeStatement(statement)
		if err == nil && s.SupportsFileVersion() {
			cursor := StringCursorBound(lower)
			if len(lower) > 0 && cursor == "" {
				return nil, xerror.SourceQueryInvalid().WithPublicDetail("The saved Workspace file version is invalid.")
			}
			return googleworkspace.WithFileVersion(ctx, cursor), nil
		}
	case gitBranchTip:
		if git.SupportsBranchCursor(statement) {
			cursor := StringCursorBound(lower)
			if len(lower) > 0 && cursor == "" {
				return nil, xerror.SourceQueryInvalid().Detail("Missing Git branch cursor")
			}
			return git.WithBranchCursor(ctx, cursor), nil
		}
	case s3Versions:
		if s3.IsVersionChanges(statement) {
			return s3.WithVersionCheckpoint(ctx, lower), nil
		}
	}
	return nil, xerror.SourceQueryInvalid().WithPublicDetail(c.Usage)
}

// Version returns the cursor only when the adapter delivered a complete read.
func (c FileCursor) Version(out *result.ExecutionResult) (string, error) {
	if out == nil || out.Error() != nil {
		return "", xerror.ValidationFailed().Detail("Expected a complete file read")
	}
	switch c.Name {
	case workspaceFileVersion:
		if out.VendorType() == catalog.OperationTypeGoogleWorkspace && out.SourceCursor != "" {
			return out.SourceCursor, nil
		}
		return "", xerror.ValidationFailed().Detail("Expected a complete Workspace row read")
	case gitBranchTip:
		if f, ok := out.Git(); ok && f != nil && f.Operation == "read" && f.BranchCursor != "" && f.RowCount == len(f.Rows) {
			return f.BranchCursor, nil
		}
		return "", xerror.ValidationFailed().Detail("Expected a complete Git branch read")
	case s3Versions:
		if f, ok := out.S3(); ok && f != nil && f.Operation == s3.VersionChanges && f.VersionCursor != "" && f.RowCount == len(f.Rows) {
			return f.VersionCursor, nil
		}
		return "", xerror.ValidationFailed().Detail("Expected a complete S3 inventory")
	default:
		return "", xerror.ValidationFailed().Detail("Unknown file cursor")
	}
}

// StringCursorBound reads a single cursor from its persisted envelope.
func StringCursorBound(raw json.RawMessage) string {
	var fields map[string]string
	if json.Unmarshal(raw, &fields) != nil || len(fields) != 1 {
		return ""
	}
	return fields["cursor"]
}
