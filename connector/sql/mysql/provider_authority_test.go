package mysql

import (
	"context"
	"database/sql/driver"
	"io"
	"testing"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
)

func TestSinkAcknowledgementError(t *testing.T) {
	guarded := providercall.WithCheck(t.Context(), func(context.Context) error { return nil })
	sink := sinkbinding.WithSinkExecution(guarded)
	ordinarySink := sinkbinding.WithSinkExecution(t.Context())
	constraint := &mysqldriver.MySQLError{Number: 3819}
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
		{"server rejection", sink, constraint, constraint},
		{"driver refused before dispatch", sink, driver.ErrBadConn, driver.ErrBadConn},
		{"driver requires preparation", sink, driver.ErrSkip, driver.ErrSkip},
		{"source response lost", guarded, mysqldriver.ErrInvalidConn, mysqldriver.ErrInvalidConn},
		{"ordinary sink response lost", ordinarySink, mysqldriver.ErrInvalidConn, writegate.ErrAcknowledgementUncertain},
		{"ordinary sink server rejection", ordinarySink, constraint, constraint},
		{"ordinary sink refused before dispatch", ordinarySink, driver.ErrBadConn, driver.ErrBadConn},
		{"ordinary source response lost", t.Context(), mysqldriver.ErrInvalidConn, mysqldriver.ErrInvalidConn},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.ErrorIs(t, sinkAcknowledgementError(tc.ctx, tc.err), tc.want)
		})
	}
}
