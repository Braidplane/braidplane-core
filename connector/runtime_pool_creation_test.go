package connector

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestPoolCreationFailureReleasesWaitersAndCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		failed := xerror.Wrapf("fixture construction failed")
		resume := make(chan struct{})
		physical := &fakeRuntimeConnector{}
		attempts := 0
		manager := newTestManager(t, 1, func(context.Context, model.DataSourceType, []byte, []byte) (Connector, error) {
			attempts++
			if attempts == 1 {
				<-resume
				return nil, failed
			}
			return physical, nil
		})
		id := testRuntimeIdentity("config", "credential")
		results := make(chan error, 2)
		acquire := func() {
			_, _, err := manager.Acquire(t.Context(), id, nil, nil)
			results <- err
		}
		go acquire()
		synctest.Wait()
		go acquire()
		synctest.Wait()
		snapshot := manager.Snapshot()
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, _, cancelErr := manager.Acquire(ctx, id, nil, nil)
		close(resume)
		for range 2 {
			require.ErrorIs(t, <-results, failed)
		}
		require.ErrorIs(t, cancelErr, context.Canceled)
		require.Equal(t, 1, snapshot.Creating)
		require.Zero(t, manager.Snapshot().Entries)
		for range 2 {
			conn, release, err := manager.Acquire(t.Context(), id, nil, nil)
			require.NoError(t, err)
			require.Same(t, physical, conn)
			require.NoError(t, release())
			require.Zero(t, manager.Snapshot().ActiveLeases)
		}
		require.Equal(t, 2, attempts)
		require.NoError(t, manager.Close())
		require.Equal(t, int32(1), physical.closeCount.Load())
	})
}

func TestPoolShutdownDuringConstructionClosesLateConnector(t *testing.T) {
	for _, provider := range []model.DataSourceType{model.DataSourceTypePostgres, model.DataSourceTypeHTTP} {
		t.Run(provider.String(), func(t *testing.T) {
			physical := &fakeRuntimeConnector{}
			var manager *Manager
			manager = newTestManager(t, 1, func(context.Context, model.DataSourceType, []byte, []byte) (Connector, error) {
				require.NoError(t, manager.Close())
				return physical, nil
			})
			id := testRuntimeIdentity("config", "credential")
			id.DataSourceType = provider
			for range 2 {
				conn, release, err := manager.Acquire(t.Context(), id, nil, nil)
				require.ErrorIs(t, err, ErrRuntimePoolClosed)
				require.Nil(t, conn)
				require.Nil(t, release)
			}
			require.Zero(t, manager.Snapshot().Entries)
			require.Equal(t, int32(1), physical.closeCount.Load())
		})
	}
}

func TestPoolRejectsInvalidSettingsAndMissingIdentity(t *testing.T) {
	factory := func(context.Context, model.DataSourceType, []byte, []byte) (Connector, error) {
		t.Fatal("unexpected construction")
		return noopTestConnector{}, nil
	}
	_, err := NewManager(nil, RuntimePoolSettings{})
	require.Error(t, err)
	_, err = NewManager(factory, RuntimePoolSettings{MaxEntries: -1})
	require.Error(t, err)
	manager := newTestManager(t, 1, factory)
	for _, id := range []RuntimeIdentity{{}, {DataSourceType: model.DataSourceTypePostgres}} {
		_, _, err := manager.Acquire(t.Context(), id, nil, nil)
		require.Error(t, err)
	}
	require.Zero(t, manager.Snapshot().Entries)
}
