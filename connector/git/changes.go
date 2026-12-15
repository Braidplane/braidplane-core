package git

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"

	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

type branchCursorKey struct{}

// WithBranchCursor supplies trusted pipeline state. The empty string starts
// a read at the current tip of the configured branch.
func WithBranchCursor(ctx context.Context, cursor string) context.Context {
	return context.WithValue(ctx, branchCursorKey{}, cursor)
}

// BranchCursor returns nil for full reads and writes.
func BranchCursor(ctx context.Context) *string {
	value, ok := ctx.Value(branchCursorKey{}).(string)
	if !ok {
		return nil
	}
	return &value
}

// SupportsBranchCursor limits checkpoints to fixed CSV and JSON reads.
func SupportsBranchCursor(raw json.RawMessage) bool {
	var fields map[string]string
	if json.Unmarshal(raw, &fields) != nil {
		return false
	}
	path := fields["path"]
	return fields["operation"] == "read" && path != "" && !strings.ContainsAny(path, "{}") && (fields["format"] == "csv" || fields["format"] == "json") && (len(fields) == 3 || len(fields) == 4 && fields["type"] == "git")
}

func (c *Connector) readBranchChange(ctx context.Context, remote string, env []string, path string, qd gitQueryData, previous string, limits types.ExecutionLimits) (*result.FileResult, error) {
	branch := strings.TrimSpace(c.config.DefaultBranch)
	if branch == "" || !limits.ReadOnly || limits.MaxResultRows <= 0 || limits.MaxResponseBytes <= 0 || sinkbinding.IsSinkExecution(ctx) || writegate.HasGuard(ctx) {
		return nil, xerror.SourceQueryInvalid().Detail("Git changes require a bounded read-only source with a saved branch")
	}
	identity, err := json.Marshal([]string{c.config.RepoURL, branch, path, qd.Format.String()})
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	digest := sha256.Sum256(identity)
	prefix := hex.EncodeToString(digest[:]) + ":"
	prior := ""
	if previous != "" {
		var ok bool
		prior, ok = strings.CutPrefix(previous, prefix)
		if !ok || len(prior) != 40 && len(prior) != 64 {
			return nil, xerror.SourceQueryInvalid().Detail("Git checkpoint does not match this file and branch")
		}
		if _, err := hex.DecodeString(prior); err != nil || strings.Trim(prior, "0") == "" || prior != strings.ToLower(prior) {
			return nil, xerror.SourceQueryInvalid().Detail("Invalid Git checkpoint commit")
		}
	}
	tip, store, cleanup, err := repostore.ReadChangedFile(ctx, remote, branch, path, prior, limits.MaxResponseBytes, env)
	if err != nil {
		return nil, err
	}
	if store == nil {
		return &result.FileResult{Format: qd.Format.String(), Operation: gitOperationRead, TargetPath: path, Rows: []map[string]any{}, BranchCursor: prefix + tip}, nil
	}
	defer cleanup()
	file, err := executeRead(ctx, store, path, qd, limits)
	if err != nil {
		return nil, err
	}
	file.BranchCursor = prefix + tip
	return file, nil
}
