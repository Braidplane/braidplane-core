//nolint:wrapcheck // database/sql requires exact driver.ErrBadConn and driver.ErrSkip values.
package postgres

import (
	"context"
	"database/sql/driver"
	"io"
	"net"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

type providerConnector struct {
	driver.Connector
}

func (c providerConnector) Connect(ctx context.Context) (driver.Conn, error) {
	connection, err := c.Connector.Connect(ctx)
	if err != nil {
		if xerror.Is(err, driver.ErrBadConn) {
			return nil, err
		}
		// The pool can open a replacement connection without a sink context.
		return nil, writegate.MarkUndispatched(err)
	}
	postgres, ok := connection.(*stdlib.Conn)
	if !ok {
		_ = connection.Close()
		return nil, xerror.Unexpected().Detail("PostgreSQL connection does not support guarded statements")
	}
	return providerConn{postgres}, nil
}

type providerConn struct {
	*stdlib.Conn
}

func (c providerConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	sink := sinkbinding.IsSinkExecution(ctx)
	if !sink && !providercall.HasCheck(ctx) {
		return c.Conn.QueryContext(ctx, query, args)
	}
	stmt, err := c.prepare(ctx, query)
	if err != nil {
		return nil, err
	}
	rows, err := stmt.QueryContext(ctx, args)
	if err != nil {
		_ = stmt.Close()
		return nil, sinkAcknowledgementError(sink, err)
	}
	postgres, ok := rows.(*stdlib.Rows)
	if !ok {
		_ = rows.Close()
		_ = stmt.Close()
		return nil, xerror.Unexpected().Detail("PostgreSQL rows do not support guarded statements")
	}
	return &preparedRows{Rows: postgres, stmt: stmt, sink: sink}, nil
}

func (c providerConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	sink := sinkbinding.IsSinkExecution(ctx)
	if !sink && !providercall.HasCheck(ctx) {
		return c.Conn.ExecContext(ctx, query, args)
	}
	if len(args) == 0 {
		if err := providercall.Check(ctx); err != nil {
			return nil, err
		}
		result, err := c.Conn.ExecContext(ctx, query, args)
		return result, sinkAcknowledgementError(sink, err)
	}
	stmt, err := c.prepare(ctx, query)
	if err != nil {
		return nil, err
	}
	defer func() { _ = stmt.Close() }()
	result, err := stmt.ExecContext(ctx, args)
	return result, sinkAcknowledgementError(sink, err)
}

// Prepare and execute on the same connection so pgx can keep its parameter types.
// The server's prepare response is a boundary before Bind and Execute.
func (c providerConn) prepare(ctx context.Context, query string) (*stdlib.Stmt, error) {
	if err := providercall.Check(ctx); err != nil {
		return nil, err
	}
	prepared, err := c.PrepareContext(ctx, query)
	if err != nil {
		return nil, err
	}
	stmt, ok := prepared.(*stdlib.Stmt)
	if !ok {
		_ = prepared.Close()
		return nil, xerror.Unexpected().Detail("PostgreSQL statement does not support guarded execution")
	}
	if err := providercall.Check(ctx); err != nil {
		_ = stmt.Close()
		return nil, err
	}
	return stmt, nil
}

type preparedRows struct {
	*stdlib.Rows
	stmt *stdlib.Stmt
	sink bool
}

func (r *preparedRows) Next(values []driver.Value) error {
	err := r.Rows.Next(values)
	if err == io.EOF { //nolint:errorlint // Only the bare driver EOF marks normal end of rows.
		return err
	}
	return sinkAcknowledgementError(r.sink, err)
}

func (r *preparedRows) Close() error {
	err := r.Rows.Close()
	_ = r.stmt.Close()
	return sinkAcknowledgementError(r.sink, err)
}

func sinkAcknowledgementError(sink bool, err error) error {
	if !sink || err == nil || xerror.Is(err, driver.ErrBadConn) || pgconn.SafeToRetry(err) {
		return err
	}
	var server *pgconn.PgError
	if xerror.As(err, &server) {
		if strings.HasPrefix(server.Code, "08") || server.Code == "40003" || server.Severity == "FATAL" || server.Severity == "PANIC" {
			return writegate.ErrAcknowledgementUncertain
		}
		return err
	}
	var network net.Error
	if xerror.Is(err, io.EOF) || xerror.Is(err, io.ErrUnexpectedEOF) || xerror.As(err, &network) ||
		xerror.Is(err, context.Canceled) || xerror.Is(err, context.DeadlineExceeded) {
		return writegate.ErrAcknowledgementUncertain
	}
	return err
}
