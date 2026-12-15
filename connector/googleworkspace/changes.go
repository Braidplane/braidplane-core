package googleworkspace

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"github.com/Braidplane/braidplane-core/connector/types"
	workspace "github.com/Braidplane/braidplane-core/pkg/connector/googleworkspace"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

type versionKey struct{}

// WithFileVersion supplies the committed cursor for an incremental row read.
// Empty means the first run. Calls without this binding still read in full.
func WithFileVersion(ctx context.Context, cursor string) context.Context {
	return context.WithValue(ctx, versionKey{}, cursor)
}

// FileVersion returns the selected file checkpoint for the encrypted worker request.
func FileVersion(ctx context.Context) *string {
	cursor, ok := ctx.Value(versionKey{}).(string)
	if !ok {
		return nil
	}
	return &cursor
}

func readScope(s workspace.Statement) (string, error) {
	raw, err := json.Marshal(s)
	if err != nil {
		return "", xerror.Unexpected().With(err)
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:]), nil
}

func (c *Connector) changedRows(ctx context.Context, s workspace.Statement, params map[string]types.TypedParam, limits types.ExecutionLimits, cursor string, start time.Time) (*result.ExecutionResult, error) {
	fail := func(err error) (*result.ExecutionResult, error) { return executionError(s, start, err), nil }
	if sinkbinding.IsSinkExecution(ctx) || !s.SupportsFileVersion() {
		return fail(xerror.SourceQueryInvalid().Detail("Choose a selected Workspace row read"))
	}
	scope, err := readScope(s)
	if err != nil {
		return fail(err)
	}
	previous := int64(0)
	invalid := xerror.SourceQueryInvalid().WithPublicDetail("The file checkpoint does not match the selected read. Use a new source step slug to read the selection in full.")
	if cursor != "" {
		key, text, found := strings.Cut(cursor, ":")
		previous, err = strconv.ParseInt(text, 10, 64)
		if !found || key != scope || err != nil || previous <= 0 || strconv.FormatInt(previous, 10) != text {
			return fail(invalid)
		}
	}
	pl := providerLimits(limits)
	before, err := c.client.SelectedReadVersion(ctx, s, pl)
	if err != nil {
		return fail(err)
	}
	if previous > before {
		return fail(invalid)
	}
	if previous == before {
		var out *result.ExecutionResult
		if s.Resource == "file" {
			out = result.NewWorkspaceFileResult(&result.FileResult{ResourceID: s.FileID, TargetPath: s.FileID, Operation: "read", Format: s.Format, Rows: []map[string]any{}, ColumnNames: []string{}}, time.Since(start).Milliseconds(), nil)
		} else {
			object := s.Resource
			if object == "spreadsheet" {
				object = "worksheet"
			}
			out = result.NewObjectRowsResult("google_workspace", &result.ObjectRowsResult{ObjectType: object, Operation: "read", Rows: []map[string]any{}, ColumnNames: []string{}}, time.Since(start).Milliseconds(), nil)
		}
		out.SourceCursor = cursor
		return out, nil
	}
	// Keep the original deadline and all execution guards for the full read.
	out, err := c.executeStatement(ctx, s, params, limits, start)
	if err != nil || out == nil || out.Error() != nil {
		return out, err
	}
	after, err := c.client.SelectedReadVersion(ctx, s, pl)
	if err != nil {
		return fail(err)
	}
	if after != before {
		return fail(xerror.ExecutionFailed().WithPublicDetail("The selected file changed during the read. Retry from the previous checkpoint."))
	}
	out.SourceCursor = scope + ":" + strconv.FormatInt(after, 10)
	return out, nil
}
