package s3

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	s3client "github.com/Braidplane/braidplane-core/connector/s3/client"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

type changeFixture struct {
	fakeProviderClient
	calls int
	prior *s3client.VersionManifest
}

func (f *changeFixture) ReadVersionChangesWithLimits(_ context.Context, req s3client.ListObjectsRequest, prior *s3client.VersionManifest, limits s3client.VersionLimits) (*s3client.VersionBatch, error) {
	f.calls++
	f.prior = prior
	if req.Bucket != "fixture" || req.Prefix != "orders/" || limits.Entries != 10000 || limits.Bytes != 30 || limits.Keys != 200 || limits.Rows < 1 {
		return nil, xerror.InvalidInput(xerror.DataSource)
	}
	batch := &s3client.VersionBatch{Candidate: s3client.VersionManifest{Scope: strings.Repeat("a", 64), Entries: []string{strings.Repeat("b", 64), strings.Repeat("c", 64)}}}
	if prior == nil {
		batch.Changes = []s3client.VersionChange{
			{CurrentVersion: s3client.CurrentVersion{Key: "orders/a", VersionID: "v1"}, Content: []byte{0, 255}},
			{CurrentVersion: s3client.CurrentVersion{Key: "orders/b", VersionID: "v2", DeleteMarker: true}},
		}
	}
	return batch, nil
}

func TestVersionRowsAndInternalCandidate(t *testing.T) {
	t.Parallel()
	client := &changeFixture{}
	c := newWithClient(Config{Bucket: "fixture", Prefix: "orders"}, client)
	stmt := json.RawMessage(`{"type":"s3","operation":"version_changes"}`)
	limits := types.ExecutionLimits{ReadOnly: true, MaxResultRows: 2, MaxResponseBytes: 1024, MaxFileBytes: 30}
	ctx := WithVersionCheckpoint(t.Context(), nil)
	output, err := c.Execute(ctx, stmt, nil, limits)
	require.NoError(t, err)
	require.NoError(t, output.Error())
	payload, ok := output.S3()
	require.True(t, ok)
	require.Equal(t, 2, payload.RowCount)
	require.Equal(t, "AP8=", payload.Rows[0]["content_base64"])
	require.Equal(t, true, payload.Rows[1]["deleted"])
	require.Nil(t, payload.Rows[1]["content_base64"])
	encoded, err := json.Marshal(payload)
	require.NoError(t, err)
	require.NotContains(t, string(encoded), strings.Repeat("a", 64))
	lower, err := json.Marshal(map[string]string{"cursor": payload.VersionCursor})
	require.NoError(t, err)
	next, err := c.Execute(WithVersionCheckpoint(ctx, lower), stmt, nil, limits)
	require.NoError(t, err)
	require.NoError(t, next.Error())
	empty, ok := next.S3()
	require.True(t, ok)
	require.NotNil(t, client.prior)
	require.Empty(t, empty.Rows)
	require.Equal(t, payload.VersionCursor, empty.VersionCursor)
	limits.MaxResultRows = 1
	rejected, err := c.Execute(ctx, stmt, nil, limits)
	require.NoError(t, err)
	require.ErrorIs(t, rejected.Error(), xerror.ExecutionRowLimitExceeded())
	limits.MaxResultRows = 2
	limits.MaxResponseBytes = 100
	rejected, err = c.Execute(ctx, stmt, nil, limits)
	require.NoError(t, err)
	require.ErrorIs(t, rejected.Error(), xerror.ExecutionResponseSizeExceeded())
}

func TestVersionReadsRejectUnboundAndExpandedScope(t *testing.T) {
	t.Parallel()
	ctx := WithVersionCheckpoint(t.Context(), nil)
	stmt := `{"operation":"version_changes"}`
	for _, tc := range []struct {
		ctx          context.Context
		prefix, stmt string
	}{
		{t.Context(), "orders", stmt},
		{providercall.WithCheck(ctx, func(context.Context) error { return nil }), "orders", stmt},
		{ctx, "", stmt},
		{ctx, "/orders", stmt},
		{ctx, "orders/../other", stmt},
		{ctx, "orders", `{"operation":"version_changes","bucket":"other"}`},
		{ctx, "orders", `{"operation":"version_changes","key":"other"}`},
		{WithVersionCheckpoint(ctx, json.RawMessage(`{"cursor":"broken"}`)), "orders", stmt},
	} {
		client := &changeFixture{}
		c := newWithClient(Config{Bucket: "fixture", Prefix: tc.prefix}, client)
		output, err := c.Execute(tc.ctx, json.RawMessage(tc.stmt), nil, types.ExecutionLimits{MaxResultRows: 2, MaxResponseBytes: 1024, MaxFileBytes: 30})
		require.NoError(t, err)
		require.Error(t, output.Error())
		require.Zero(t, client.calls)
	}
}
