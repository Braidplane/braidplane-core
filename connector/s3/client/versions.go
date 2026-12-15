package client

import (
	"context"
	"slices"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/schemaquota"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// CurrentVersion identifies the latest listed version of one key. Only an
// explicit current delete marker establishes removal. Absence does not.
type CurrentVersion struct {
	Key          string
	VersionID    string
	DeleteMarker bool
}

type versionMarker struct{ key, id string }

func (m versionMarker) valid(prefix string) bool {
	return strings.HasPrefix(m.key, prefix) && len(m.key) <= 1024 && strings.TrimSpace(m.id) != "" && len(m.id) <= 1024
}

// ListCurrentVersions inventories one versioned prefix without downloading
// object bodies. The entry limit includes older versions and delete markers.
// Multiple pages do not constitute a point-in-time snapshot.
func (c *Client) ListCurrentVersions(ctx context.Context, req ListObjectsRequest, maxEntries int) ([]CurrentVersion, error) {
	if strings.TrimSpace(req.Bucket) == "" || req.Prefix == "" || !strings.HasSuffix(req.Prefix, "/") || maxEntries < 1 || maxEntries > 10000 {
		return nil, xerror.InvalidInput(xerror.DataSource).Detail("Supply a bucket, a nonempty prefix ending in / and a version limit from 1 to 10000")
	}
	ctx, opts := c.guardedOptions(ctx)
	input := &s3.ListObjectVersionsInput{Bucket: aws.String(req.Bucket), Prefix: aws.String(req.Prefix)}
	invalid := xerror.ConnectionFailed(xerror.DataSource).Detail("S3 returned an inconsistent version listing")
	limit := xerror.ExecutionRowLimitExceeded().Detail("Narrow the versioned S3 prefix")
	seen := make(map[versionMarker]int)
	var pageNumber int
	var lastKey, previousKey string
	keys := make(map[string]bool)
	latest := make(map[string]bool)
	current := []CurrentVersion{}
	add := func(key, id *string, isLatest *bool, deleted bool) error {
		marker := versionMarker{aws.ToString(key), aws.ToString(id)}
		if !marker.valid(req.Prefix) || isLatest == nil || seen[marker] != 0 || marker.key < previousKey {
			return invalid
		}
		if len(seen) >= maxEntries {
			return limit
		}
		if err := schemaquota.Charge(ctx, 1, len(marker.key)+len(marker.id)); err != nil {
			return err
		}
		seen[marker] = pageNumber
		lastKey = max(lastKey, marker.key)
		keys[marker.key] = true
		if *isLatest {
			if latest[marker.key] {
				return invalid
			}
			if marker.id == "null" {
				return xerror.InvalidInput(xerror.DataSource).Detail("Current S3 versions must have stable non-null version IDs")
			}
			latest[marker.key] = true
			current = append(current, CurrentVersion{Key: marker.key, VersionID: marker.id, DeleteMarker: deleted})
		}
		return nil
	}
	for pageNumber = 1; pageNumber <= 100; pageNumber++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		remaining := maxEntries - len(seen)
		if remaining <= 0 {
			return nil, limit
		}
		if remaining > 1000 {
			remaining = 1000
		}
		input.MaxKeys = aws.Int32(int32(remaining))
		page, err := c.client.ListObjectVersions(ctx, input, opts...)
		if err != nil {
			return nil, mapProviderError(err)
		}
		count := len(page.Versions) + len(page.DeleteMarkers)
		if page.IsTruncated == nil || len(page.CommonPrefixes) > 0 || count > int(*input.MaxKeys) || aws.ToString(page.Name) != req.Bucket || aws.ToString(page.Prefix) != req.Prefix {
			return nil, invalid
		}
		for _, v := range page.Versions {
			if err := add(v.Key, v.VersionId, v.IsLatest, false); err != nil {
				return nil, err
			}
		}
		for _, v := range page.DeleteMarkers {
			if err := add(v.Key, v.VersionId, v.IsLatest, true); err != nil {
				return nil, err
			}
		}
		next := versionMarker{aws.ToString(page.NextKeyMarker), aws.ToString(page.NextVersionIdMarker)}
		if !*page.IsTruncated {
			if next != (versionMarker{}) || len(keys) != len(latest) {
				return nil, invalid
			}
			slices.SortFunc(current, func(a, b CurrentVersion) int { return strings.Compare(a.Key, b.Key) })
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if err := providercall.Check(ctx); err != nil {
				return nil, err
			}
			return current, nil
		}
		// Accept only cursors anchored to a returned version at the page boundary.
		// MinIO can append cache metadata to the continuation key. Match
		// the boundary against the actual key, then send the token verbatim.
		boundary := next
		if c.explicitEndpoint && next.key == lastKey+"[minio_cache:v2,return:]" {
			boundary.key = lastKey
		}
		if boundary.key != lastKey || seen[boundary] != pageNumber {
			return nil, invalid
		}
		if err := schemaquota.Charge(ctx, 0, len(next.key)+len(next.id)); err != nil {
			return nil, err
		}
		previousKey = lastKey
		input.KeyMarker, input.VersionIdMarker = page.NextKeyMarker, page.NextVersionIdMarker
	}
	return nil, limit
}
