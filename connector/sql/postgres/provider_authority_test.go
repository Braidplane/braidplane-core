package postgres

import (
	"context"
	"database/sql/driver"
	"io"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

type refusedProviderConnector struct {
	driver.Connector
	err error
}

func (c refusedProviderConnector) Connect(context.Context) (driver.Conn, error) {
	return nil, c.err
}

func TestPostgresSinkReconnectPreservesUndispatchedProof(t *testing.T) {
	connector := providerConnector{refusedProviderConnector{err: &pgconn.PgError{Code: "28P01", Severity: "FATAL"}}}
	_, err := connector.Connect(sinkbinding.WithSinkExecution(t.Context()))
	mapped := mapPostgresError(err)
	require.True(t, writegate.IsUndispatched(mapped))
	require.ErrorIs(t, mapped, xerror.InvalidCredentials())

	_, err = connector.Connect(t.Context())
	require.True(t, writegate.IsUndispatched(err))
	require.ErrorIs(t, mapPostgresError(err), xerror.InvalidCredentials())

	_, err = (providerConnector{refusedProviderConnector{err: driver.ErrBadConn}}).Connect(t.Context())
	require.Same(t, driver.ErrBadConn, err)
}

func TestSinkAcknowledgementError(t *testing.T) {
	constraint := &pgconn.PgError{Code: "23514", Severity: "ERROR"}
	for _, tc := range []struct {
		name string
		sink bool
		err  error
		want error
	}{
		{name: "result read truncated", sink: true, err: io.ErrUnexpectedEOF, want: writegate.ErrAcknowledgementUncertain},
		{name: "deadline after dispatch", sink: true, err: context.DeadlineExceeded, want: writegate.ErrAcknowledgementUncertain},
		{name: "statement completion unknown", sink: true, err: &pgconn.PgError{Code: "40003"}, want: writegate.ErrAcknowledgementUncertain},
		{name: "constraint rejection", sink: true, err: constraint, want: constraint},
		{name: "driver refused before dispatch", sink: true, err: driver.ErrBadConn, want: driver.ErrBadConn},
		{name: "source read truncated", err: io.ErrUnexpectedEOF, want: io.ErrUnexpectedEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.ErrorIs(t, sinkAcknowledgementError(tc.sink, tc.err), tc.want)
		})
	}
}
