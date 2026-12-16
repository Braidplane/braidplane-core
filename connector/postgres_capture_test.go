package connector

import (
	"context"
	"net/netip"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
)

func TestPostgresCaptureFactory(t *testing.T) {
	t.Parallel()
	id := RuntimeIdentity{OrganizationSlug: "tenant", DataSourceSlug: "source", DataSourceType: model.DataSourceTypePostgres, ConfigVersion: "c1", CredentialVersion: "v2"}
	config := []byte(`{"host":"localhost","port":5432,"database":"orders","user":"ignored","password":"ignored"}`)
	credentials := []byte(`{"username":"reader","password":"synthetic"}`)
	allowed := providercall.WithCheck(t.Context(), func(context.Context) error { return nil })
	denied := providercall.WithCheck(t.Context(), func(context.Context) error { return context.Canceled })
	var lease *captureLease
	factory := func(ctx context.Context, kind model.DataSourceType, cfg, creds []byte) (Connector, error) {
		require.Equal(t, id.OrganizationSlug, ctx.Value(organizationSlugContextKey{}))
		require.Equal(t, id.DataSourceSlug, ctx.Value(dataSourceSlugContextKey{}))
		conn, err := NewConnector(ctx, kind, cfg, creds)
		require.NoError(t, err)
		lease = conn.(*captureLease)
		require.Error(t, conn.TestConnection(ctx))
		_, err = conn.Execute(ctx, nil, nil)
		require.Error(t, err)
		return conn, nil
	}
	m, err := NewManager(NewConnectorWithTracing(NewConnectorWithTransportPolicy(factory, true)), RuntimePoolSettings{})
	require.NoError(t, err)
	reject := func(context.Context, postgres.Config) (postgres.CaptureResult, error) {
		t.Fatal("unexpected capture")
		return postgres.CaptureResult{}, nil
	}
	_, err = m.postgresCapture(t.Context(), id, config, credentials, reject)
	require.ErrorIs(t, err, errCaptureFactory)
	_, err = m.postgresCapture(denied, id, config, credentials, reject)
	require.ErrorIs(t, err, context.Canceled)
	missing := id
	missing.CredentialVersion = ""
	_, err = m.postgresCapture(allowed, missing, config, credentials, reject)
	require.ErrorIs(t, err, errCaptureFactory)
	require.Nil(t, lease)
	called := false
	_, err = m.postgresCapture(allowed, id, config, credentials, func(ctx context.Context, cfg postgres.Config) (postgres.CaptureResult, error) {
		called = true
		require.Equal(t, "reader", cfg.User)
		require.Equal(t, "synthetic", cfg.Password)
		require.True(t, transportsecurity.PlaintextAllowed(ctx))
		return postgres.CaptureResult{}, context.Canceled
	})
	require.ErrorIs(t, err, context.Canceled)
	require.True(t, called)
	require.Zero(t, *lease)
	require.Zero(t, m.Snapshot().Entries)
	require.NoError(t, m.Close())
	_, err = m.postgresCapture(allowed, id, config, credentials, reject)
	require.ErrorIs(t, err, ErrRuntimePoolClosed)

	endpoint := PrivatePostgresEndpoint{OrganizationSlug: id.OrganizationSlug, SourceSlug: id.DataSourceSlug, Host: "localhost", Address: netip.MustParseAddrPort("127.0.0.1:5432")}
	pinned, err := NewManager(NewConnectorWithPrivatePostgres(NewConnector, endpoint), RuntimePoolSettings{})
	require.NoError(t, err)
	defer func() { require.NoError(t, pinned.Close()) }()
	_, err = pinned.postgresCapture(allowed, id, config, credentials, reject)
	require.ErrorIs(t, err, errCaptureFactory)
}
