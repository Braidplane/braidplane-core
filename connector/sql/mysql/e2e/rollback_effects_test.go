package mysql_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/sql/mysql"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestRejectedBatchCanConsumeGeneratedIDs(t *testing.T) {
	if testing.Short() {
		t.Skip("requires isolated MySQL fixture")
	}
	t.Parallel()
	ctx := transportsecurity.WithPlaintext(t.Context())
	open := func() *mysql.Connector {
		t.Helper()
		conn, err := mysql.New(ctx, getTestConfig())
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, conn.Close()) })
		return conn
	}
	observer, writer := open(), open()
	_, err := executeSQL(ctx, observer, `CREATE TABLE fixture_generated_id (
 id BIGINT AUTO_INCREMENT PRIMARY KEY, quantity INT NOT NULL CHECK(quantity > 0)
 ) ENGINE=InnoDB AUTO_INCREMENT=100`, nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_, err := executeSQL(cleanup, observer, "DROP TABLE fixture_generated_id", nil)
		require.NoError(t, err)
	})

	_, err = executeSQL(sinkbinding.WithSinkExecution(ctx), writer,
		"INSERT INTO fixture_generated_id (quantity) SELECT quantity FROM input",
		map[string]any{
			sinkbinding.InternalInputRows:    []map[string]any{{"quantity": int64(1)}, {"quantity": int64(-1)}},
			sinkbinding.InternalInputColumns: []string{"quantity"},
		})
	require.ErrorIs(t, err, xerror.DestinationConstraintViolation())
	require.False(t, writegate.IsUndispatched(err))

	// Use a different pool to check both the rows and the next generated ID.
	empty, err := executeSQL(ctx, observer, "SELECT id FROM fixture_generated_id", nil)
	require.NoError(t, err)
	require.Empty(t, empty.Rows)
	_, err = executeSQL(ctx, observer, "INSERT INTO fixture_generated_id (quantity) VALUES (2)", nil)
	require.NoError(t, err)
	advanced, err := executeSQL(ctx, observer, "SELECT id FROM fixture_generated_id WHERE id > 100", nil)
	require.NoError(t, err)
	require.Len(t, advanced.Rows, 1)
}
