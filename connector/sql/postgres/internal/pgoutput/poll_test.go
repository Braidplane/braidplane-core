package pgoutput

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/stretchr/testify/require"
)

func TestPollCancellation(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	writer, reader := net.Pipe()
	defer func() { _ = writer.Close() }()
	defer func() { _ = reader.Close() }()
	started := make(chan struct{})
	result := make(chan error, 1)
	go func() {
		result <- flush(ctx, writer, func() error {
			close(started)
			_, err := writer.Write([]byte("blocked"))
			return err
		})
	}()
	<-started
	cancel()
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		t.Fatal("cancellation did not interrupt the write")
	}

	last, revoke := context.WithCancel(t.Context())
	defer revoke()
	last = providercall.WithCheck(last, func(context.Context) error {
		revoke()
		return nil
	})
	batch, err := finish(last, []Commit{{End: 1}})
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, batch)
}
