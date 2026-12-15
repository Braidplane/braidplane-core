package mongo

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/types"
)

func TestCaptureRequiresTrustedWindow(t *testing.T) {
	t.Parallel()
	c := &Connector{}
	limits := types.ExecutionLimits{ReadOnly: true, MaxResultRows: 3, MaxResponseBytes: 2048, ConnectorTimeout: time.Second}
	stmt := json.RawMessage(`{"operation":"collection_changes","collection":"items"}`)
	name, ok := CaptureCollection(stmt)
	require.True(t, ok)
	require.Equal(t, "items", name)
	ctx := WithCaptureWindow(t.Context(), CaptureWindow{})
	copyWindow := CaptureWindowFromContext(ctx)
	copyWindow.Lower = "changed"
	require.Empty(t, CaptureWindowFromContext(ctx).Lower)
	for _, tc := range []struct {
		ctx   context.Context
		query json.RawMessage
	}{
		{t.Context(), stmt},
		{WithDelegatedSavedRead(ctx, "items"), stmt},
		{WithCaptureWindow(ctx, CaptureWindow{Lower: "invalid"}), stmt},
		{WithCaptureWindow(ctx, CaptureWindow{Upper: "invalid"}), stmt},
		{ctx, json.RawMessage(`{"operation":"collection_changes","collection":"items","filter":{}}`)},
		{ctx, json.RawMessage(`{"operation":"collection_changes","collection":"{{name}}"}`)},
		{ctx, json.RawMessage(`{"operation":"delete_many","collection":"items"}`)},
	} {
		out, err := c.Execute(tc.ctx, tc.query, nil, limits)
		require.NoError(t, err)
		require.Error(t, out.Error())
	}
}
