//nolint:wrapcheck // database/sql requires exact driver.ErrSkip and driver.ErrBadConn values.
package mysql

import (
	"context"
	"database/sql/driver"
	"io"
	"net"

	mysqldriver "github.com/go-sql-driver/mysql"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// providerConnector checks each driver dispatch, including retries made by
// database/sql and the prepare and execute phases of parameterized statements.
type providerConnector struct {
	driver.Connector
}

func (c providerConnector) Connect(ctx context.Context) (driver.Conn, error) {
	if err := providercall.Check(ctx); err != nil {
		return nil, err
	}
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		if xerror.Is(err, driver.ErrBadConn) {
			return nil, err
		}
		// The pool can open a replacement connection without a sink context.
		return nil, writegate.MarkUndispatched(mapStartupError(err))
	}
	guarded, ok := conn.(mysqlDriverConn)
	if !ok {
		_ = conn.Close()
		return nil, xerror.Unexpected().Detail("MySQL driver connection does not support guarded dispatch")
	}
	return providerConn{guarded}, nil
}

type mysqlDriverConn interface {
	driver.Conn
	driver.ConnBeginTx
	driver.ConnPrepareContext
	driver.ExecerContext
	driver.NamedValueChecker
	driver.Pinger
	driver.QueryerContext
	driver.SessionResetter
	driver.Validator
}

type providerConn struct {
	mysqlDriverConn
}

func (c providerConn) Ping(ctx context.Context) error {
	if err := providercall.Check(ctx); err != nil {
		return err
	}
	return c.mysqlDriverConn.Ping(ctx)
}

func (c providerConn) BeginTx(ctx context.Context, options driver.TxOptions) (driver.Tx, error) {
	if err := providercall.Check(ctx); err != nil {
		return nil, err
	}
	return c.mysqlDriverConn.BeginTx(ctx, options)
}

func (c providerConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	if err := providercall.Check(ctx); err != nil {
		return nil, err
	}
	stmt, err := c.mysqlDriverConn.PrepareContext(ctx, query)
	if err != nil {
		return nil, err
	}
	guarded, ok := stmt.(mysqlDriverStmt)
	if !ok {
		_ = stmt.Close()
		return nil, xerror.Unexpected().Detail("MySQL driver statement does not support guarded dispatch")
	}
	return providerStmt{guarded}, nil
}

func (c providerConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if err := providercall.Check(ctx); err != nil {
		return nil, err
	}
	result, err := c.mysqlDriverConn.ExecContext(ctx, query, args)
	return result, sinkExecutionError(ctx, err)
}

func (c providerConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if err := providercall.Check(ctx); err != nil {
		return nil, err
	}
	rows, err := c.mysqlDriverConn.QueryContext(ctx, query, args)
	return rows, sinkExecutionError(ctx, err)
}

type mysqlDriverStmt interface {
	driver.Stmt
	driver.NamedValueChecker
	driver.StmtExecContext
	driver.StmtQueryContext
}

type providerStmt struct {
	mysqlDriverStmt
}

func (s providerStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	if err := providercall.Check(ctx); err != nil {
		return nil, err
	}
	result, err := s.mysqlDriverStmt.ExecContext(ctx, args)
	return result, sinkExecutionError(ctx, err)
}

func (s providerStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	if err := providercall.Check(ctx); err != nil {
		return nil, err
	}
	rows, err := s.mysqlDriverStmt.QueryContext(ctx, args)
	return rows, sinkExecutionError(ctx, err)
}

func sinkExecutionError(ctx context.Context, err error) error {
	if err == nil || !sinkbinding.IsSinkExecution(ctx) {
		return err
	}
	// The MySQL driver uses ErrBadConn only when a write can be safely retried.
	var network net.Error
	if xerror.Is(err, mysqldriver.ErrInvalidConn) || xerror.Is(err, mysqldriver.ErrMalformPkt) ||
		xerror.Is(err, mysqldriver.ErrPktSync) || xerror.Is(err, mysqldriver.ErrPktSyncMul) ||
		xerror.Is(err, io.EOF) || xerror.Is(err, io.ErrUnexpectedEOF) || xerror.Is(err, io.ErrShortWrite) ||
		xerror.As(err, &network) || xerror.Is(err, context.Canceled) || xerror.Is(err, context.DeadlineExceeded) {
		return writegate.ErrAcknowledgementUncertain
	}
	const mysqlCheckConstraintViolated = 3819
	var serverErr *mysqldriver.MySQLError
	if xerror.As(err, &serverErr) && serverErr.Number == mysqlCheckConstraintViolated {
		// A failed check can leave trigger effects. Return the diagnosis without rollback proof.
		return xerror.DestinationConstraintViolation().WithPublicDetail("Review the destination constraints and the values produced for this write. Verify destination state before repeating a write.")
	}
	return err
}
