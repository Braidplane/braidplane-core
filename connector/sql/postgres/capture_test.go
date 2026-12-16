package postgres

import (
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
)

func TestCaptureConnectionPolicy(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	config := Config{Host: "source.invalid", Port: 5432, User: "reader", Password: "synthetic", Database: "test"}
	config.DialFunc = func(context.Context, string, string) (net.Conn, error) {
		t.Fatal("unauthorized dial")
		return nil, context.Canceled
	}
	cfg, err := captureConfig(ctx, config)
	require.NoError(t, err)
	require.Empty(t, cfg.Fallbacks)
	require.NotNil(t, cfg.TLSConfig)
	require.False(t, cfg.TLSConfig.InsecureSkipVerify)
	require.Equal(t, config.Host, cfg.TLSConfig.ServerName)
	require.Equal(t, "database", cfg.RuntimeParams["replication"])
	require.Equal(t, 8<<20, cfg.MaxProtocolMessageBodyLen)
	denied := providercall.WithCheck(ctx, func(context.Context) error { return context.Canceled })
	_, err = cfg.DialFunc(denied, "tcp", "source.invalid:5432")
	require.ErrorIs(t, err, context.Canceled)
	source := CaptureSource{SystemID: 1, Digest: [32]byte{1}, Table: "items", Slot: "test", Schema: "public", Publication: "feed"}
	unexpected := func(context.Context) (uint64, error) { t.Fatal("unexpected claim"); return 0, nil }
	_, err = ReadCapture(ctx, config, source, types.ExecutionLimits{}, unexpected)
	require.ErrorIs(t, err, errCaptureSource)
	setup := CaptureSetup{Slot: source.Slot, Publication: source.Publication, Schema: source.Schema, Table: source.Table}
	reserve := func(context.Context, CaptureSource) error { t.Fatal("unexpected reservation"); return nil }
	_, err = StartCapture(ctx, config, setup, types.ExecutionLimits{}, reserve)
	require.ErrorIs(t, err, errCaptureSource)
	config.Authorize = func(context.Context) error { return context.Canceled }
	allowed := providercall.WithCheck(ctx, func(context.Context) error { return nil })
	_, err = ReadCapture(allowed, config, source, types.ExecutionLimits{}, unexpected)
	require.ErrorIs(t, err, context.Canceled)
	_, err = StartCapture(allowed, config, setup, types.ExecutionLimits{}, reserve)
	require.ErrorIs(t, err, context.Canceled)
	_, err = StartCapture(allowed, config, setup, types.ExecutionLimits{}, nil)
	require.ErrorIs(t, err, errCaptureSource)
	config.SSLMode = "disable"
	_, err = captureConfig(transportsecurity.WithPlaintext(ctx), config)
	require.ErrorIs(t, err, errCaptureSource)
	config.Host = "127.0.0.1"
	_, err = captureConfig(ctx, config)
	require.ErrorIs(t, err, errCaptureSource)
}

func TestCaptureRevokedBeforeLogin(t *testing.T) {
	t.Parallel()
	client, server := net.Pipe()
	defer func() { _ = server.Close(); _ = client.Close() }()
	require.NoError(t, server.SetReadDeadline(time.Now().Add(time.Second)))
	dialed := false
	config := Config{Host: "127.0.0.1", Port: 5432, User: "reader", Password: "synthetic", Database: "test", SSLMode: "disable", Authorize: providercall.Check}
	config.DialFunc = func(context.Context, string, string) (net.Conn, error) {
		dialed = true
		return client, nil
	}
	ctx := providercall.WithCheck(transportsecurity.WithPlaintext(t.Context()), func(context.Context) error {
		if dialed {
			return context.Canceled
		}
		return nil
	})
	source := CaptureSource{SystemID: 1, Digest: [32]byte{1}, Table: "items", Slot: "test", Schema: "public", Publication: "feed"}
	_, err := ReadCapture(ctx, config, source, types.ExecutionLimits{ConnectorTimeout: time.Second}, func(context.Context) (uint64, error) {
		t.Fatal("unexpected claim")
		return 0, nil
	})
	require.True(t, dialed)
	require.ErrorIs(t, err, context.Canceled)
	n, err := server.Read(make([]byte, 1))
	require.Zero(t, n)
	require.ErrorIs(t, err, io.EOF)
}
