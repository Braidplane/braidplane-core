package queriessvc

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestLimitFailurePreservesConnectorPayload(t *testing.T) {
	t.Parallel()
	file := &result.FileResult{Operation: "read", TargetPath: "orders.csv"}
	rows := []map[string]any{{"id": 1}}
	s := service{}
	for _, original := range []*result.ExecutionResult{
		result.NewMongoDBResult(&result.MongoDBResult{OperationType: "find", Documents: rows}, 17, nil),
		result.NewObjectRowsResult("hubspot", &result.ObjectRowsResult{ObjectType: "orders", Rows: rows, RowCount: 1}, 17, nil),
		result.NewFTPResult(file, 17, nil),
		result.NewGitResult(file, 17, nil),
		result.NewWorkspaceFileResult(file, 17, nil),
	} {
		t.Run(original.Type().String(), func(t *testing.T) {
			encoded, err := json.Marshal(original)
			require.NoError(t, err)
			limit := types.ExecutionLimits{MaxResponseBytes: int64(len(encoded))}
			require.NoError(t, s.enforceResultLimits(original, limit))
			limit.MaxResponseBytes--
			err = s.enforceResultLimits(original, limit)
			require.ErrorIs(t, err, xerror.ExecutionResponseSizeExceeded())
			wrapped := resultWithError(original, err)
			require.ErrorIs(t, wrapped.Error(), err)
			require.NoError(t, original.Error())
			require.Equal(t, original.Type(), wrapped.Type())
			require.Equal(t, original.VendorType(), wrapped.VendorType())
			require.Equal(t, int64(17), wrapped.DurationMs())
			require.Equal(t, original, resultWithError(wrapped, nil))
		})
	}
}

func TestAdmissionCancellationAfterGrantHandsOffCapacity(t *testing.T) {
	t.Parallel()
	a := newLocalConnectorAdmission()
	key := localConnectorAdmissionKey{organizationSlug: "team", dataSourceSlug: "feed"}
	release, err := a.acquire(t.Context(), key, 1, 2, time.Second)
	require.NoError(t, err)
	// Stage the race deterministically. The first waiter's context expires
	// just as its ready channel closes, before it can return a release function.
	first := &localConnectorAdmissionWaiter{ready: make(chan struct{})}
	second := &localConnectorAdmissionWaiter{ready: make(chan struct{})}
	a.queues[key].waiters = []*localConnectorAdmissionWaiter{first, second}
	a.queued = 2
	release()
	require.True(t, first.granted)
	require.False(t, second.granted)
	a.cancelWaiter(key, first)
	require.True(t, second.granted)
	requireLocalAdmissionState(t, a, key, 1, 0)
	a.releaseFunc(key)()
	require.Empty(t, a.queues)
	require.Zero(t, a.active)
}

func TestAdmissionCancellationRemovesOnlyExpiredWaiter(t *testing.T) {
	t.Parallel()
	a := newLocalConnectorAdmission()
	key := localConnectorAdmissionKey{organizationSlug: "team", dataSourceSlug: "feed"}
	release, err := a.acquire(t.Context(), key, 1, 2, time.Second)
	require.NoError(t, err)
	first := &localConnectorAdmissionWaiter{ready: make(chan struct{})}
	a.queues[key].waiters = []*localConnectorAdmissionWaiter{first}
	a.queued = 1
	ctx, cancel := context.WithDeadline(t.Context(), time.Unix(1, 0))
	defer cancel()
	_, err = a.acquire(ctx, key, 1, 2, time.Minute)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	requireLocalAdmissionState(t, a, key, 1, 1)
	release()
	require.True(t, first.granted)
	a.releaseFunc(key)()
	require.Empty(t, a.queues)
}
