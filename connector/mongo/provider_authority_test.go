package mongo

import (
	"context"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestMongoSavedReadRejectsCleanupForOtherCursor(t *testing.T) {
	t.Parallel()
	ctx := WithDelegatedSavedRead(t.Context(), "items")
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	opts := options.Client()
	authority := bindProviderAuthority(ctx, cancel, opts, Config{Database: "saved"}, "127.0.0.1:27017", time.Second)
	t.Cleanup(authority.ocsp.CloseIdleConnections)
	reply, err := bson.Marshal(bson.D{{Key: "cursor", Value: bson.D{
		{Key: "id", Value: int64(17)}, {Key: "ns", Value: "saved.items"}, {Key: "firstBatch", Value: bson.A{}},
	}}})
	require.NoError(t, err)
	opts.Monitor.Succeeded(ctx, &event.CommandSucceededEvent{CommandFinishedEvent: event.CommandFinishedEvent{CommandName: "find"}, Reply: reply})
	for _, id := range []int64{17, 18} {
		command, err := bson.Marshal(bson.D{{Key: "killCursors", Value: "items"}, {Key: "cursors", Value: bson.A{id}}})
		require.NoError(t, err)
		opts.Monitor.Started(ctx, &event.CommandStartedEvent{CommandName: "killCursors", DatabaseName: "saved", Command: command})
		if id == 17 {
			require.NoError(t, context.Cause(ctx))
		}
	}
	require.ErrorIs(t, context.Cause(ctx), errForeignCursor)
}

func TestMongoCertificateStatusChecksAuthorityAndPublicEgress(t *testing.T) {
	t.Parallel()
	denied := xerror.Forbidden(xerror.DataSource).Detail("Synthetic authority refusal")
	var revoke atomic.Bool
	ctx := providercall.WithCheck(t.Context(), func(context.Context) error {
		if revoke.Load() {
			return denied
		}
		return nil
	})
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	authority := bindProviderAuthority(ctx, cancel, options.Client(), Config{AllowPrivateHosts: true}, "127.0.0.1:27017", time.Second)
	t.Cleanup(authority.ocsp.CloseIdleConnections)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://127.0.0.1:27018/status", strings.NewReader("synthetic certificate request"))
	require.NoError(t, err)
	response, err := authority.RoundTrip(req)
	if response != nil {
		defer func(response *http.Response) { _ = response.Body.Close() }(response)
	}
	require.ErrorContains(t, err, "non-public ip")

	revoke.Store(true)
	req, err = http.NewRequestWithContext(t.Context(), http.MethodPost, "http://example.test/status", strings.NewReader("synthetic certificate request"))
	require.NoError(t, err)
	response, err = authority.RoundTrip(req)
	if response != nil {
		defer func(response *http.Response) { _ = response.Body.Close() }(response)
	}
	require.ErrorIs(t, err, denied)
}
