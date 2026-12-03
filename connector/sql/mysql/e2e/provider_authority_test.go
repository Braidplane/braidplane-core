package mysql_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/sql/mysql"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestMySQLProviderAuthorityChecksDriverDispatch(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable MySQL")
	}
	t.Parallel()
	ctx := transportsecurity.WithPlaintext(t.Context())
	config := getTestConfig()
	refused := xerror.New(xerror.KindForbidden, "SYNTHETIC_REVOCATION", "synthetic authority revoked")
	deny := providercall.WithCheck(ctx, func(context.Context) error { return refused })
	conn, err := mysql.New(deny, config)
	require.Nil(t, conn)
	require.ErrorIs(t, err, refused)

	conn, err = mysql.New(ctx, config)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close()) })
	require.Positive(t, conn.SQLPoolStats().Idle)

	reads := 0
	denyFollowup := providercall.WithCheck(ctx, func(context.Context) error {
		reads++
		if reads > 1 {
			return refused
		}
		return nil
	})
	schema, err := conn.IntrospectSchema(denyFollowup)
	require.ErrorIs(t, err, refused)
	require.Nil(t, schema)
	require.Equal(t, 2, reads, "the table list must be followed by a guarded column lookup")

	params := map[string]any{"email": "synthetic@example.test"}
	const statement = "SELECT {{email}} AS guarded_marker"
	checks := 0
	denyExecute := providercall.WithCheck(ctx, func(context.Context) error {
		checks++
		if checks == 4 {
			return refused
		}
		return nil
	})
	rows, err := executeSQLWithLimits(denyExecute, conn, statement, params, types.ExecutionLimits{ReadOnly: true})
	require.ErrorIs(t, err, refused)
	require.Nil(t, rows)
	require.Equal(t, 4, checks, "read-only begin, query attempt, prepare, and execute must be checked")

	allowed := providercall.WithCheck(ctx, func(context.Context) error { return nil })
	rows, err = executeSQLWithLimits(allowed, conn, statement, params, types.ExecutionLimits{ReadOnly: true})
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"guarded_marker": "synthetic@example.test"}}, rows.Rows)
	schema, err = conn.IntrospectSchema(allowed)
	require.NoError(t, err)
	require.NotEmpty(t, schema.Tables)
}
