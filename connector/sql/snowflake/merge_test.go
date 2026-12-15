package snowflake

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	snowflakeclient "github.com/Braidplane/braidplane-core/connector/sql/snowflake/client"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/stretchr/testify/require"
)

const mergeExample = `MERGE INTO DB.PUBLIC.CUSTOMERS AS dst
USING (SELECT * FROM input) AS src
ON dst."ID" = src."ID"
WHEN MATCHED THEN UPDATE ALL BY NAME
WHEN NOT MATCHED THEN INSERT ALL BY NAME`

func TestMergeShape(t *testing.T) {
	t.Parallel()
	require.True(t, SupportsPipelineSinkSQL(mergeExample))
	require.True(t, SupportsPipelineSinkSQL(strings.ToLower(mergeExample)+";"))
	for _, invalid := range []string{
		strings.Replace(mergeExample, `src."ID"`, `src."id"`, 1),
		strings.Replace(mergeExample, "SELECT *", "SELECT ID", 1),
		strings.Replace(mergeExample, "FROM input", "FROM other", 1),
		strings.Replace(mergeExample, "UPDATE ALL BY NAME", "DELETE", 1),
		strings.Replace(mergeExample, "WHEN MATCHED", "WHEN MATCHED AND false", 1),
		mergeExample + "; SELECT 1",
	} {
		require.False(t, SupportsPipelineSinkSQL(invalid), invalid)
	}
}

func TestMergeValidatesInputBeforeDispatch(t *testing.T) {
	t.Parallel()
	raw, err := json.Marshal(map[string]string{"type": "snowflake", "sql": mergeExample})
	require.NoError(t, err)
	for _, tc := range []struct {
		columns any
		rows    []map[string]any
	}{
		{[]any{"ID", "NAME"}, []map[string]any{{"ID": "a"}}},
		{[]any{"ID", "ID"}, []map[string]any{{"ID": "a"}}},
		{[]any{"ID", false}, []map[string]any{{"ID": "a"}}},
		{[]string{"ID"}, []map[string]any{{"ID": "same"}, {"ID": "same"}}},
		{[]string{"ID"}, []map[string]any{{"ID": " "}}},
		{[]string{"ID"}, []map[string]any{{"ID": nil}}},
		{[]string{"ID"}, []map[string]any{{"ID": 1}}},
		{[]string{"ID"}, []map[string]any{{"ID": "x", "extra": "y"}}},
		{[]string{"ID", "NAME"}, []map[string]any{{"ID": "x"}}},
		{[]string{"ID", "NAME"}, []map[string]any{{"ID": "x", "NAME": false}}},
		{[]string{"ID", "ID"}, []map[string]any{{"ID": "x"}}},
		{[]string{"id"}, []map[string]any{{"id": "x"}}},
		{[]string{"ID"}, nil},
	} {
		_, _, err := prepareStatement(raw, map[string]any{sinkbinding.InternalInputRows: tc.rows, sinkbinding.InternalInputColumns: tc.columns})
		require.Error(t, err)
	}
}

type mergeRecorder struct {
	fakeProviderClient
	calls int
	stmt  string
}

func (m *mergeRecorder) Execute(_ context.Context, stmt string, args []any, query bool, _ snowflakeclient.RowScanner) (snowflakeclient.Result, error) {
	m.calls++
	m.stmt = stmt
	if query || len(args) != 1 || args[0] != `[{"ID":"a","NAME":"O'Reilly"}]` {
		return snowflakeclient.Result{}, xerror.Unexpected()
	}
	return snowflakeclient.Result{RowCount: 1}, nil
}

func TestKeyedMergeRequiresWritableSink(t *testing.T) {
	t.Parallel()
	raw, err := json.Marshal(map[string]string{"type": "snowflake", "sql": mergeExample})
	require.NoError(t, err)
	params := map[string]types.TypedParam{
		sinkbinding.InternalInputRows:    {Value: []map[string]any{{"ID": "a", "NAME": "O'Reilly"}}},
		sinkbinding.InternalInputColumns: {Value: []any{"NAME", "ID"}},
	}
	client := &mergeRecorder{}
	c := newTestConnector(client)
	ctx := sinkbinding.WithSinkExecution(t.Context())
	out, err := c.Execute(ctx, raw, params, types.ExecutionLimits{ReadOnly: true})
	require.NoError(t, err)
	require.ErrorIs(t, out.Error(), xerror.DataSourceReadOnly())
	out, err = c.Execute(t.Context(), raw, params)
	require.NoError(t, err)
	require.Error(t, out.Error())
	out, err = c.Execute(ctx, raw, nil)
	require.NoError(t, err)
	require.Error(t, out.Error())
	require.Zero(t, client.calls)
	out, err = c.Execute(ctx, raw, params)
	require.NoError(t, err)
	require.NoError(t, out.Error())
	require.Equal(t, 1, client.calls)
	require.Equal(t, strings.Replace(mergeExample, "SELECT * FROM input", `SELECT value:"NAME"::STRING AS "NAME", value:"ID"::STRING AS "ID" FROM TABLE(FLATTEN(INPUT => PARSE_JSON(?)))`, 1), client.stmt)
}
