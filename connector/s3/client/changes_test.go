package client

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestVersionChanges(t *testing.T) {
	t.Parallel()
	var gets atomic.Int32
	var stage atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Has("versions") {
			w.Header().Set("Content-Type", "application/xml")
			_, _ = io.WriteString(w, "<ListVersionsResult><Name>fixture-bucket</Name><Prefix>orders/</Prefix>"+versionEnd)
			version := func(kind, key, id string) {
				_, _ = fmt.Fprintf(w, "<%s><Key>orders/%s</Key><VersionId>%s</VersionId><IsLatest>true</IsLatest></%s>", kind, key, id, kind)
			}
			version("Version", "a", "v1")
			if stage.Load() == 0 {
				version("Version", "b", "v1")
				version("Version", "c", "v1")
				version("Version", "gone", "v1")
			} else {
				version("Version", "b", "v+2=")
				version("DeleteMarker", "c", "d1")
				version("Version", "new", "v1")
			}
			_, _ = io.WriteString(w, "</ListVersionsResult>")
			return
		}
		gets.Add(1)
		id := "v1"
		if stage.Load() > 0 {
			switch r.URL.Path {
			case "/fixture-bucket/orders/b":
				id = "v+2="
			case "/fixture-bucket/orders/new":
			default:
				t.Errorf("unexpected download %q", r.URL.Path)
			}
		}
		assert.Equal(t, id, q.Get("versionId"))
		if r.URL.Path == "/fixture-bucket/orders/new" {
			switch stage.Load() {
			case 1:
				id = "different"
			case 2:
				w.Header().Set("Content-Range", "bytes 0-1/4")
			case 3:
				w.Header().Set("Content-Length", "3")
			}
		}
		w.Header().Set("X-Amz-Version-Id", id)
		_, _ = io.WriteString(w, "ok")
	}))
	defer server.Close()
	ctx := transportsecurity.WithPlaintext(t.Context())
	c, err := New(ctx, Config{Endpoint: server.URL, Region: "us-east-1", AllowPrivateHosts: true, ForcePathStyle: true}, Credentials{AccessKeyID: "synthetic-access", SecretAccessKey: "synthetic-secret"})
	require.NoError(t, err)
	defer func() { require.NoError(t, c.Close()) }()
	req := ListObjectsRequest{Bucket: "fixture-bucket", Prefix: "orders/"}
	initial, err := c.ReadVersionChanges(ctx, req, nil, 10, 8)
	require.NoError(t, err)
	require.Len(t, initial.Changes, 4)
	require.Equal(t, int32(4), gets.Swap(0))
	prior := &initial.Candidate
	require.NotContains(t, fmt.Sprint(prior), "orders/")
	stage.Store(4)
	for _, limits := range []VersionLimits{
		{Entries: 10, Keys: 3, Rows: 4, Bytes: 8},
		{Entries: 10, Keys: 4, Rows: 2, Bytes: 8},
	} {
		rejected, err := c.ReadVersionChangesWithLimits(ctx, req, prior, limits)
		require.ErrorIs(t, err, xerror.ExecutionRowLimitExceeded())
		require.Nil(t, rejected)
		require.Zero(t, gets.Load())
	}
	for i := int32(1); i <= 3; i++ {
		stage.Store(i)
		failed, err := c.ReadVersionChanges(ctx, req, prior, 10, 10)
		require.Error(t, err)
		require.Nil(t, failed)
		require.Equal(t, int32(2), gets.Swap(0))
	}
	stage.Store(4)
	failed, err := c.ReadVersionChanges(ctx, req, prior, 10, 3)
	require.ErrorIs(t, err, xerror.ExecutionResponseSizeExceeded())
	require.Nil(t, failed)
	require.Equal(t, int32(2), gets.Swap(0))
	for range 2 {
		changed, err := c.ReadVersionChanges(ctx, req, prior, 10, 4)
		require.NoError(t, err)
		require.Equal(t, []VersionChange{
			{CurrentVersion: CurrentVersion{Key: "orders/b", VersionID: "v+2="}, Content: []byte("ok")},
			{CurrentVersion: CurrentVersion{Key: "orders/c", VersionID: "d1", DeleteMarker: true}},
			{CurrentVersion: CurrentVersion{Key: "orders/new", VersionID: "v1"}, Content: []byte("ok")},
		}, changed.Changes)
		require.Equal(t, int32(2), gets.Swap(0))
		replay, err := c.ReadVersionChanges(ctx, req, &changed.Candidate, 10, 4)
		require.NoError(t, err)
		require.Empty(t, replay.Changes)
		require.Equal(t, changed.Candidate, replay.Candidate)
		require.Zero(t, gets.Load())
	}
	req.Prefix = "other/"
	invalid, err := c.ReadVersionChanges(ctx, req, prior, 10, 4)
	require.Error(t, err)
	require.Nil(t, invalid)
}
