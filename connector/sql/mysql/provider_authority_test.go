package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"io"
	"sync/atomic"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

type testDriverConnector struct {
	connect func(context.Context) (driver.Conn, error)
}

func (c testDriverConnector) Connect(ctx context.Context) (driver.Conn, error) {
	return c.connect(ctx)
}

func (testDriverConnector) Driver() driver.Driver { return nil }

type pooledTestConnection struct{ mysqlDriverConn }

func (pooledTestConnection) Close() error                       { return nil }
func (pooledTestConnection) IsValid() bool                      { return true }
func (pooledTestConnection) ResetSession(context.Context) error { return nil }

func TestConnectionFailurePreservesUndispatchedProof(t *testing.T) {
	sink := sinkbinding.WithSinkExecution(t.Context())
	refused := xerror.ConnectionFailed(xerror.DataSource)
	for _, tc := range []struct {
		name         string
		ctx          context.Context
		cause        error
		want         error
		undispatched bool
	}{
		{name: "sink startup failure", ctx: sink, cause: io.EOF, want: refused, undispatched: true},
		{name: "startup without a sink context", ctx: t.Context(), cause: io.EOF, want: refused, undispatched: true},
		{name: "credential refusal", ctx: sink, cause: &mysqldriver.MySQLError{Number: 1045}, want: xerror.InvalidCredentials(), undispatched: true},
		{name: "driver can retry", ctx: sink, cause: driver.ErrBadConn, want: driver.ErrBadConn},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn := providerConnector{testDriverConnector{connect: func(context.Context) (driver.Conn, error) {
				return nil, tc.cause
			}}}
			_, err := conn.Connect(tc.ctx)
			require.ErrorIs(t, err, tc.cause)
			require.ErrorIs(t, err, tc.want)
			require.Equal(t, tc.undispatched, writegate.IsUndispatched(err))
			if xerror.Is(tc.cause, driver.ErrBadConn) {
				require.Same(t, driver.ErrBadConn, err)
			}
		})
	}
}

func TestWaitingSinkReceivesUndispatchedProof(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	refused := xerror.ConnectionFailed(xerror.DataSource)
	var connections atomic.Int32
	opener := make(chan bool, 1)
	db := sql.OpenDB(providerConnector{testDriverConnector{connect: func(ctx context.Context) (driver.Conn, error) {
		if connections.Add(1) == 1 {
			return pooledTestConnection{}, nil
		}
		opener <- sinkbinding.IsSinkExecution(ctx)
		return nil, refused
	}}})
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(1)
	held, err := db.Conn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = held.Close() })
	waiting := make(chan error, 1)
	go func() {
		conn, err := db.Conn(sinkbinding.WithSinkExecution(ctx))
		if conn != nil {
			_ = conn.Close()
		}
		waiting <- err
	}()
	require.Eventually(t, func() bool { return db.Stats().WaitCount == 1 }, 3*time.Second, 10*time.Millisecond)
	require.ErrorIs(t, held.Raw(func(any) error { return driver.ErrBadConn }), driver.ErrBadConn)

	select {
	case err := <-waiting:
		select {
		case sinkContext := <-opener:
			require.False(t, sinkContext, "the SQL pool opens the replacement with its own context")
		default:
			t.Fatal("the SQL pool did not attempt to open a replacement connection")
		}
		require.ErrorIs(t, err, refused)
		require.True(t, writegate.IsUndispatched(err))
	case <-ctx.Done():
		t.Fatal("the SQL pool did not return the connection failure")
	}
}

func TestSinkExecutionError(t *testing.T) {
	guarded := providercall.WithCheck(t.Context(), func(context.Context) error { return nil })
	sink := sinkbinding.WithSinkExecution(guarded)
	ordinarySink := sinkbinding.WithSinkExecution(t.Context())
	constraint := &mysqldriver.MySQLError{Number: 3819, Message: "private constraint name"}
	refused := &mysqldriver.MySQLError{Number: 1142}
	for _, tc := range []struct {
		name string
		ctx  context.Context
		err  error
		want error
	}{
		{"response lost", sink, mysqldriver.ErrInvalidConn, writegate.ErrAcknowledgementUncertain},
		{"response malformed", sink, mysqldriver.ErrMalformPkt, writegate.ErrAcknowledgementUncertain},
		{"partial request sent", sink, io.ErrShortWrite, writegate.ErrAcknowledgementUncertain},
		{"deadline after dispatch", sink, context.DeadlineExceeded, writegate.ErrAcknowledgementUncertain},
		{"check constraint", sink, constraint, xerror.DestinationConstraintViolation()},
		{"other server rejection", sink, refused, refused},
		{"driver refused before dispatch", sink, driver.ErrBadConn, driver.ErrBadConn},
		{"driver requires preparation", sink, driver.ErrSkip, driver.ErrSkip},
		{"source response lost", guarded, mysqldriver.ErrInvalidConn, mysqldriver.ErrInvalidConn},
		{"ordinary sink response lost", ordinarySink, mysqldriver.ErrInvalidConn, writegate.ErrAcknowledgementUncertain},
		{"ordinary sink check constraint", ordinarySink, constraint, xerror.DestinationConstraintViolation()},
		{"ordinary source check constraint", t.Context(), constraint, constraint},
		{"ordinary sink refused before dispatch", ordinarySink, driver.ErrBadConn, driver.ErrBadConn},
		{"ordinary source response lost", t.Context(), mysqldriver.ErrInvalidConn, mysqldriver.ErrInvalidConn},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := sinkExecutionError(tc.ctx, tc.err)
			require.ErrorIs(t, got, tc.want)
			if xerror.Is(tc.want, xerror.DestinationConstraintViolation()) {
				require.False(t, writegate.IsUndispatched(got))
				require.NotContains(t, got.Error(), constraint.Message)
				require.Contains(t, xerror.PublicDetail(got), "Verify destination state before repeating a write.")
			}
		})
	}
}
