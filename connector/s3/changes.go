package s3

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"strings"

	s3client "github.com/Braidplane/braidplane-core/connector/s3/client"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/resourcescope"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

const VersionChanges = "version_changes"

type versionInput struct{}

type versionReader interface {
	ReadVersionChangesWithLimits(context.Context, s3client.ListObjectsRequest, *s3client.VersionManifest, s3client.VersionLimits) (*s3client.VersionBatch, error)
}

// WithVersionCheckpoint binds a trusted previous inventory to one pipeline read.
// An empty lower bound starts a new inventory. Query parameters cannot replace it.
func WithVersionCheckpoint(ctx context.Context, lower json.RawMessage) context.Context {
	return context.WithValue(ctx, versionInput{}, json.RawMessage(append([]byte(nil), lower...)))
}

// VersionCheckpoint returns a copy for the encrypted worker request.
// A non-nil pointer to an empty string represents the initial inventory.
func VersionCheckpoint(ctx context.Context) *string {
	lower, ok := ctx.Value(versionInput{}).(json.RawMessage)
	if !ok {
		return nil
	}
	bound := string(lower)
	return &bound
}

func previousManifest(raw json.RawMessage) (*s3client.VersionManifest, error) {
	invalid := xerror.SourceQueryInvalid().Detail("Expected an S3 version manifest cursor")
	var envelope map[string]string
	if len(raw) > 16384 || json.Unmarshal(raw, &envelope) != nil || len(envelope) != 1 {
		return nil, invalid
	}
	var previous s3client.VersionManifest
	cursor := envelope["cursor"]
	if json.Unmarshal([]byte(cursor), &previous) != nil {
		return nil, invalid
	}
	encoded, err := json.Marshal(previous)
	if err != nil || string(encoded) != cursor {
		return nil, invalid
	}
	return &previous, nil
}

// IsVersionChanges accepts no bucket, key or other request overrides.
func IsVersionChanges(statement json.RawMessage) bool {
	var fields map[string]string
	return json.Unmarshal(statement, &fields) == nil && fields["operation"] == VersionChanges && (len(fields) == 1 || len(fields) == 2 && fields["type"] == "s3")
}

func (c *Connector) versionChanges(ctx context.Context, statement json.RawMessage, limits types.ExecutionLimits) (*result.FileResult, error) {
	raw, bound := ctx.Value(versionInput{}).(json.RawMessage)
	if !bound || writegate.HasGuard(ctx) || sinkbinding.IsSinkExecution(ctx) || providercall.HasCheck(ctx) {
		return nil, xerror.SourceQueryInvalid().Detail("S3 version_changes requires an incremental pipeline source without delegated access")
	}
	if !IsVersionChanges(statement) {
		return nil, xerror.SourceQueryInvalid().Detail("Use only operation version_changes and the configured S3 bucket and prefix")
	}
	prefix := normalizePrefix(c.config.Prefix)
	if !resourcescope.ValidRelativeKey(strings.TrimSuffix(prefix, "/"), false) || (c.config.Prefix != prefix && c.config.Prefix != strings.TrimSuffix(prefix, "/")) {
		return nil, xerror.SourceQueryInvalid().Detail("Configure a nonempty relative S3 prefix")
	}
	var prior *s3client.VersionManifest
	if len(raw) > 0 {
		var err error
		prior, err = previousManifest(raw)
		if err != nil {
			return nil, err
		}
	}
	reader, ok := c.client.(versionReader)
	if !ok {
		return nil, xerror.ExecutionUnavailable()
	}
	limit := limits.MaxResponseBytes
	if limit <= 0 {
		limit = limits.HTTPMaxResponseBytes
	}
	if limit <= 0 || limits.MaxResultRows <= 0 {
		return nil, xerror.SourceQueryInvalid().Detail("Set positive row and response limits for S3 version_changes")
	}
	downloadLimit := limit
	if limits.MaxFileBytes > 0 {
		downloadLimit = min(downloadLimit, limits.MaxFileBytes)
	}
	// Keep the escaped fingerprint list within the 16 KiB recovery bound.
	const maxKeys = 200
	batch, err := reader.ReadVersionChangesWithLimits(ctx, s3client.ListObjectsRequest{Bucket: c.config.Bucket, Prefix: prefix}, prior, s3client.VersionLimits{Entries: 10000, Keys: maxKeys, Rows: limits.MaxResultRows, Bytes: downloadLimit})
	if err != nil {
		return nil, err
	}
	if len(batch.Candidate.Entries) > maxKeys {
		return nil, xerror.ExecutionRowLimitExceeded().WithPublicDetail("Narrow the versioned S3 prefix to 200 current keys or fewer.")
	}
	if len(batch.Changes) > limits.MaxResultRows {
		return nil, xerror.ExecutionRowLimitExceeded()
	}
	cursor, err := json.Marshal(batch.Candidate)
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	rows := make([]map[string]any, 0, len(batch.Changes))
	for _, change := range batch.Changes {
		var content any
		if !change.DeleteMarker {
			content = base64.StdEncoding.EncodeToString(change.Content)
		}
		rows = append(rows, map[string]any{"key": change.Key, "version_id": change.VersionID, "deleted": change.DeleteMarker, "content_base64": content})
	}
	payload := &result.FileResult{Operation: VersionChanges, Format: "json", Rows: rows, RowCount: len(rows), ColumnNames: []string{"key", "version_id", "deleted", "content_base64"}, VersionCursor: string(cursor)}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	if int64(len(encoded)) > limit {
		return nil, xerror.ExecutionResponseSizeExceeded()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return payload, nil
}
