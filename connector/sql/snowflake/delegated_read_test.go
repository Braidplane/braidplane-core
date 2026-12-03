package snowflake

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

const savedFixtureConfig = `{"account":"synthetic-account","database":"DB","schema":"PUBLIC","warehouse":"WH","role":"READER","connect_timeout":1}`

func TestSnowflakeSavedReadAdmission(t *testing.T) {
	t.Parallel()
	compiled, err := prepareDelegatedRead([]byte(savedFixtureConfig), []byte(`{"type":"snowflake","sql":"SELECT ID FROM \"DB\".PUBLIC.\"order.items\" WHERE ID >= {{ min }} ORDER BY ID LIMIT 2"}`), false)
	require.NoError(t, err)
	require.Equal(t, "order.items", compiled.Table)
	require.Equal(t, `SELECT ID FROM "DB".PUBLIC."order.items" WHERE ID >= ? ORDER BY ID LIMIT 2`, compiled.Original)
	require.Equal(t, `SELECT ID FROM IDENTIFIER(?) WHERE ID >= ? ORDER BY ID LIMIT 2`, compiled.Referencing)
	for _, query := range []string{
		`SELECT id FROM ORDERS WHERE id >= {{ min }} ORDER BY id LIMIT 2`,
		`SELECT "some column" FROM "DB"."PUBLIC"."some.table" WHERE "some column" = 'O''Brien'`,
		`select * from public.orders where active = TRUE and status is not null`,
	} {
		raw, err := json.Marshal(map[string]string{"type": "snowflake", "sql": query})
		require.NoError(t, err)
		require.True(t, SupportsDelegatedSavedRead([]byte(savedFixtureConfig), raw), query)
	}
	for _, query := range []string{
		`SELECT * FROM OTHER.PUBLIC.ORDERS`,
		`SELECT * FROM DB.OTHER.ORDERS`,
		`SELECT * FROM "public".ORDERS`,
		`SELECT * FROM "DB"."PUBLIC"."{{table}}"`,
		`SELECT EXTERNAL_CALLBACK(id) FROM ORDERS`,
		`SELECT * FROM ORDERS JOIN CUSTOMERS ON ORDERS.ID=CUSTOMERS.ID`,
		`SELECT * FROM @stage/path`,
		`SELECT * FROM IDENTIFIER($target)`,
		`SELECT * FROM ORDERS; CALL WORK()`,
		`COPY INTO @destination FROM ORDERS`,
		`SELECT * FROM ORDERS WHERE ID = 'escaped\'; CALL WORK() --'`,
	} {
		raw, err := json.Marshal(map[string]string{"type": "snowflake", "sql": query})
		require.NoError(t, err)
		require.False(t, SupportsDelegatedSavedRead([]byte(savedFixtureConfig), raw), query)
		require.False(t, SupportsDelegatedPipelineRead([]byte(savedFixtureConfig), raw), query)
	}
	file := []byte(`{"type":"snowflake","sql":"SELECT ID FROM ORDERS","format":"file"}`)
	require.False(t, SupportsDelegatedSavedRead([]byte(savedFixtureConfig), file))
	require.True(t, SupportsDelegatedPipelineRead([]byte(savedFixtureConfig), file))
}
