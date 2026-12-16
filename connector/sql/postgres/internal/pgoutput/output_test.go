package pgoutput

import (
	"context"
	"encoding/json"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestCaptureOutput(t *testing.T) {
	t.Parallel()
	r := Relation{columnNames: []string{"id", "part", "value"}, Layout: Layout{Columns: 3, Key: []int{1, 0}}}
	id, part, empty := "9007199254740993", "a&b", ""
	before, after := []*string{&id, &part, nil}, []*string{&id, &part, &empty}
	txs := []Commit{
		{End: math.MaxUint64 - 1, Changes: []Change{{After: before}, {Before: before, After: after}}},
		{End: math.MaxUint64, Changes: []Change{{Before: after}}},
	}
	ctx := t.Context()
	out, err := r.ChangeResult(ctx, txs, types.ExecutionLimits{})
	require.NoError(t, err)
	require.Equal(t, 3, out.RowCount)
	require.Equal(t, []string{"operation", "end_lsn", "ordinal", "row_key", "before_row", "after_row"}, out.ColumnNames)
	for i, op := range []string{"insert", "update", "delete"} {
		require.Equal(t, op, out.Rows[i]["operation"])
		require.JSONEq(t, `{"id":"9007199254740993","part":"a&b"}`, out.Rows[i]["row_key"].(string))
	}
	require.Nil(t, out.Rows[0]["before_row"])
	require.JSONEq(t, `{"id":"9007199254740993","part":"a&b","value":null}`, out.Rows[1]["before_row"].(string))
	require.JSONEq(t, `{"id":"9007199254740993","part":"a&b","value":""}`, out.Rows[1]["after_row"].(string))
	require.Equal(t, "1", out.Rows[1]["ordinal"])
	require.Equal(t, "0", out.Rows[2]["ordinal"])
	require.Equal(t, "18446744073709551615", out.Rows[2]["end_lsn"])
	require.Nil(t, out.Rows[2]["after_row"])

	snapshot, err := r.SnapshotResult(ctx, 42, [][][]byte{{[]byte(id), []byte(part), {}}}, types.ExecutionLimits{})
	require.NoError(t, err)
	require.Equal(t, out.ColumnNames, snapshot.ColumnNames)
	require.Equal(t, "snapshot", snapshot.Rows[0]["operation"])
	require.Equal(t, out.Rows[1]["after_row"], snapshot.Rows[0]["after_row"])
	require.Equal(t, out.Rows[2]["row_key"], snapshot.Rows[0]["row_key"])
	encoded, err := json.Marshal(out)
	require.NoError(t, err)
	limits := types.ExecutionLimits{MaxResponseBytes: int64(len(encoded)), MaxResultRows: 3}
	exact, err := r.ChangeResult(ctx, txs, limits)
	require.NoError(t, err)
	require.Equal(t, out, exact)
	limits.MaxResponseBytes--
	none, err := r.ChangeResult(ctx, txs, limits)
	require.ErrorIs(t, err, xerror.ExecutionResponseSizeExceeded())
	require.Zero(t, none)
	none, err = r.ChangeResult(ctx, txs, types.ExecutionLimits{MaxResultRows: 2})
	require.ErrorIs(t, err, xerror.ExecutionRowLimitExceeded())
	require.Zero(t, none)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	none, err = r.ChangeResult(canceled, txs, types.ExecutionLimits{})
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, none)
	bad := "\xff"
	txs[1].Changes[0].Before = []*string{&id, &part, &bad}
	none, err = r.ChangeResult(ctx, txs, types.ExecutionLimits{})
	require.ErrorIs(t, err, errTuple)
	require.Zero(t, none)
}
