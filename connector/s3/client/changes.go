package client

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// VersionManifest stores fingerprints instead of raw keys and version IDs.
// The caller scopes each manifest to a single data source and operation.
type VersionManifest struct {
	Scope   string   `json:"scope"`
	Entries []string `json:"entries"`
}

type VersionChange struct {
	CurrentVersion
	Content []byte
}

type VersionBatch struct {
	Changes   []VersionChange
	Candidate VersionManifest
}

func fingerprint(fields ...string) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%q", fields)))
	return hex.EncodeToString(sum[:])
}

// ReadVersionChanges returns a candidate for the caller to commit only after
// delivery. A missing key drops out of the next scan without emitting a delete.
// If it reappears it will be delivered again.
func (c *Client) ReadVersionChanges(ctx context.Context, req ListObjectsRequest, prior *VersionManifest, maxEntries int, maxBytes int64) (*VersionBatch, error) {
	if maxBytes <= 0 || maxBytes == math.MaxInt64 {
		return nil, xerror.InvalidInput(xerror.DataSource).Detail("Supply a bounded S3 change byte limit")
	}
	scope := fingerprint(req.Bucket, req.Prefix)
	known := map[string]bool{}
	if prior != nil {
		invalid := xerror.InvalidInput(xerror.DataSource).Detail("Invalid S3 version checkpoint for this prefix")
		if prior.Scope != scope || len(prior.Entries) > 10000 || prior.Entries == nil {
			return nil, invalid
		}
		for _, id := range prior.Entries {
			if len(id) != 64 || known[id] {
				return nil, invalid
			}
			if _, err := hex.DecodeString(id); err != nil {
				return nil, invalid
			}
			known[id] = true
		}
	}
	versions, err := c.ListCurrentVersions(ctx, req, maxEntries)
	if err != nil {
		return nil, err
	}
	batch := &VersionBatch{Candidate: VersionManifest{Scope: scope, Entries: make([]string, 0, len(versions))}}
	for _, v := range versions {
		kind := "object"
		if v.DeleteMarker {
			kind = "delete"
		}
		id := fingerprint(scope, v.Key, v.VersionID, kind)
		batch.Candidate.Entries = append(batch.Candidate.Entries, id)
		if known[id] {
			continue
		}
		change := VersionChange{CurrentVersion: v}
		if !v.DeleteMarker {
			change.Content, err = c.readVersion(ctx, req.Bucket, v, maxBytes)
			if err != nil {
				return nil, err
			}
			maxBytes -= int64(len(change.Content))
		}
		batch.Changes = append(batch.Changes, change)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := providercall.Check(ctx); err != nil {
		return nil, err
	}
	return batch, nil
}

func (c *Client) readVersion(ctx context.Context, bucket string, v CurrentVersion, remaining int64) ([]byte, error) {
	resp, err := c.getObjectVersion(ctx, bucket, v.Key, &v.VersionID)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.ContentLength == nil || *resp.ContentLength < 0 {
		return nil, xerror.ExecutionFailed().Detail("Missing S3 version length")
	}
	if *resp.ContentLength > remaining {
		return nil, xerror.ExecutionResponseSizeExceeded()
	}
	body, err := readLimited(resp.Body, max(remaining, 1))
	if err != nil {
		return nil, err
	}
	if int64(len(body)) != *resp.ContentLength {
		return nil, xerror.ExecutionFailed().Detail("Incomplete S3 version body")
	}
	return body, nil
}
