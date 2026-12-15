package client

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/schemaquota"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func versionListingClient(t *testing.T, first, second string) (*Client, *atomic.Int32) {
	t.Helper()
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, "/fixture-bucket", strings.TrimSuffix(r.URL.Path, "/"))
		q := r.URL.Query()
		assert.True(t, q.Has("versions"))
		assert.Equal(t, "orders/", q.Get("prefix"))
		page := first
		if calls.Add(1) > 1 {
			key := "orders/a"
			if strings.Contains(first, "[minio_cache:v2,return:]") {
				key += "[minio_cache:v2,return:]"
			}
			assert.Equal(t, key, q.Get("key-marker"))
			assert.Equal(t, "v+2=", q.Get("version-id-marker"))
			page = second
		}
		w.Header().Set("Content-Type", "application/xml")
		_, _ = io.WriteString(w, `<ListVersionsResult><Name>fixture-bucket</Name><Prefix>orders/</Prefix>`+page+`</ListVersionsResult>`)
	}))
	t.Cleanup(server.Close)
	client, err := New(transportsecurity.WithPlaintext(t.Context()), Config{Endpoint: server.URL, Region: "us-east-1", AllowPrivateHosts: true, ForcePathStyle: true}, Credentials{AccessKeyID: "synthetic-access", SecretAccessKey: "synthetic-secret"})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, client.Close()) })
	return client, &calls
}

const (
	versionMore  = `<IsTruncated>true</IsTruncated><NextKeyMarker>orders/a</NextKeyMarker><NextVersionIdMarker>v+2=</NextVersionIdMarker>`
	versionStart = versionMore + `<Version><Key>orders/a</Key><VersionId>v+2=</VersionId><IsLatest>true</IsLatest></Version>`
	versionEnd   = `<IsTruncated>false</IsTruncated>`
	oldObject    = `<Version><Key>orders/a</Key><VersionId>v1</VersionId><IsLatest>false</IsLatest></Version>`
)

func TestListCurrentVersions(t *testing.T) {
	t.Parallel()
	c, calls := versionListingClient(t, versionStart, versionEnd+oldObject+`<DeleteMarker><Key>orders/b</Key><VersionId>d2</VersionId><IsLatest>true</IsLatest></DeleteMarker><Version><Key>orders/b</Key><VersionId>v1</VersionId><IsLatest>false</IsLatest></Version>`)
	ctx := transportsecurity.WithPlaintext(t.Context())
	req := ListObjectsRequest{Bucket: "fixture-bucket", Prefix: "orders/"}
	got, err := c.ListCurrentVersions(ctx, req, 4)
	require.NoError(t, err)
	require.Equal(t, []CurrentVersion{{Key: "orders/a", VersionID: "v+2="}, {Key: "orders/b", VersionID: "d2", DeleteMarker: true}}, got)
	require.Equal(t, int32(2), calls.Load())
	calls.Store(0)
	denied := xerror.Forbidden(xerror.DataSource)
	guarded := providercall.WithCheck(ctx, func(context.Context) error {
		if calls.Load() > 0 {
			return denied
		}
		return nil
	})
	got, err = c.ListCurrentVersions(guarded, req, 4)
	require.ErrorIs(t, err, denied)
	require.Nil(t, got)
	require.Equal(t, int32(1), calls.Load())
	calls.Store(0)
	got, err = c.ListCurrentVersions(schemaquota.WithQuota(ctx, 2, 1000), req, 4)
	require.Error(t, err)
	require.Nil(t, got)
}

func TestListCurrentVersionsRejectsInconsistentPages(t *testing.T) {
	t.Parallel()
	for name, page := range map[string]string{
		"invented cursor":    strings.ReplaceAll(versionMore, "orders/a", "orders/z") + oldObject,
		"unknown version":    strings.ReplaceAll(versionMore, "v+2=", "v9") + oldObject,
		"backwards key":      versionEnd + strings.ReplaceAll(strings.ReplaceAll(oldObject, "orders/a", "orders/0"), "false", "true"),
		"earlier key":        strings.ReplaceAll(versionMore, "v+2=", "v1") + oldObject + strings.ReplaceAll(oldObject, "orders/a", "orders/b"),
		"missing status":     oldObject,
		"cursor cycle":       versionMore + oldObject,
		"multiple current":   versionEnd + strings.Replace(oldObject, "false", "true", 1),
		"no current":         versionEnd + strings.Replace(oldObject, "orders/a", "orders/c", 1),
		"outside prefix":     versionEnd + strings.Replace(oldObject, "orders/", "other/", 1),
		"duplicate":          versionEnd + strings.Replace(oldObject, "v1", "v+2=", 1),
		"null version":       versionEnd + `<DeleteMarker><Key>orders/b</Key><VersionId>null</VersionId><IsLatest>true</IsLatest></DeleteMarker>`,
		"incomplete markers": fmt.Sprintf("<IsTruncated>true</IsTruncated><NextKeyMarker>orders/a</NextKeyMarker>%s", oldObject),
	} {
		t.Run(name, func(t *testing.T) {
			c, calls := versionListingClient(t, versionStart, page)
			got, err := c.ListCurrentVersions(transportsecurity.WithPlaintext(t.Context()), ListObjectsRequest{Bucket: "fixture-bucket", Prefix: "orders/"}, 10)
			require.Error(t, err)
			require.Nil(t, got)
			require.Equal(t, int32(2), calls.Load())
		})
	}
}

func TestVersionInventoryLimitsAndEmptyPrefix(t *testing.T) {
	t.Parallel()
	ctx := transportsecurity.WithPlaintext(t.Context())
	req := ListObjectsRequest{Bucket: "fixture-bucket", Prefix: "orders/"}
	c, calls := versionListingClient(t, versionStart, versionEnd)
	versions, err := c.ListCurrentVersions(ctx, req, 1)
	require.ErrorIs(t, err, xerror.ExecutionRowLimitExceeded())
	require.Nil(t, versions)
	require.Equal(t, int32(1), calls.Load())
	c, calls = versionListingClient(t, versionEnd, "")
	versions, err = c.ListCurrentVersions(ctx, req, 1)
	require.NoError(t, err)
	require.Empty(t, versions)
	require.Equal(t, int32(1), calls.Load())
}

func TestMinIOContinuationPreservesOpaqueKeyAndChecksVersion(t *testing.T) {
	t.Parallel()
	ctx := transportsecurity.WithPlaintext(t.Context())
	req := ListObjectsRequest{Bucket: "fixture-bucket", Prefix: "orders/"}
	start := strings.Replace(versionStart, "orders/a</NextKeyMarker>", "orders/a[minio_cache:v2,return:]</NextKeyMarker>", 1)
	c, calls := versionListingClient(t, start, versionEnd+oldObject)
	got, err := c.ListCurrentVersions(ctx, req, 3)
	require.NoError(t, err)
	require.Equal(t, []CurrentVersion{{Key: "orders/a", VersionID: "v+2="}}, got)
	require.Equal(t, int32(2), calls.Load())
	for _, invalid := range []string{strings.Replace(start, "v+2=", "missing", 1), strings.Replace(start, "orders/a[", "orders/b[", 1), strings.Replace(start, "return:]", "return:]extra", 1)} {
		c, calls = versionListingClient(t, invalid, versionEnd)
		got, err = c.ListCurrentVersions(ctx, req, 3)
		require.Error(t, err)
		require.Nil(t, got)
		require.Equal(t, int32(1), calls.Load())
	}
}
