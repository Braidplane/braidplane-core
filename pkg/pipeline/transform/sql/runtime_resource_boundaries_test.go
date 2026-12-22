package sql

import (
	"math"
	"testing"

	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/model"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestSQLBoundaryRowBytes(t *testing.T) {
	// Two array delimiters, two row delimiters, five bytes for the field,
	// three raw bytes and one row separator.
	input := runtimeColumn([]byte{0, 1, 2})
	query := Transform{SQL: "SELECT v FROM input"}
	out, err := NewRuntime(Limits{MaxOutputBytes: 13}).Execute(query, input)
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"v": []byte{0, 1, 2}}}, out.Rows)
	out, err = NewRuntime(Limits{MaxOutputBytes: 12}).Execute(query, input)
	require.Nil(t, out)
	require.True(t, xerror.Is(err, ErrOutputBytesExceeded), err)
}

func TestSQLBoundaryJSONEncodingFailure(t *testing.T) {
	out, err := NewRuntime().Execute(Transform{SQL: "SELECT v FROM input", OutputKind: model.TransformOutputKindJSON}, runtimeColumn(math.Inf(1)))
	require.Nil(t, out)
	require.ErrorContains(t, err, "marshal transform JSON output")
	require.ErrorContains(t, err, "unsupported value")
}

// SQL parsing normalizes literal widths. Exercise the evaluator with typed
// AST values so narrowing a count or offset cannot silently change the slice.
func TestSQLBoundaryTypedLimits(t *testing.T) {
	rows := []map[string]any{{"v": 1}, {"v": 2}, {"v": 3}}
	got, err := applyLimit(nil, rows)
	require.NoError(t, err)
	require.Equal(t, rows, got)
	for _, count := range []any{int8(1), int16(1), int32(1), int64(1), uint(1), uint8(1), uint16(1), uint32(1), uint64(1), " 1 "} {
		got, err = applyLimit(&ast.Limit{Offset: ast.NewValueExpr(" 1 ", "", ""), Count: ast.NewValueExpr(count, "", "")}, rows)
		require.NoError(t, err, "%T", count)
		require.Equal(t, []map[string]any{{"v": 2}}, got, "%T", count)
	}
}

func TestSQLBoundaryInvalidLimits(t *testing.T) {
	for _, tc := range []struct {
		count  ast.ExprNode
		detail string
	}{
		{ast.NewValueExpr(uint(math.MaxUint), "", ""), "exceeds int range"},
		{ast.NewValueExpr("1.5", "", ""), "parse LIMIT string"},
		{ast.NewValueExpr(1.5, "", ""), "unsupported LIMIT literal type"},
		{&ast.ColumnNameExpr{}, "unsupported LIMIT expression type"},
	} {
		got, err := applyLimit(&ast.Limit{Count: tc.count}, []map[string]any{{"v": 1}})
		require.Nil(t, got)
		require.ErrorContains(t, err, tc.detail)
	}
	got, err := applyLimit(&ast.Limit{Offset: ast.NewValueExpr(-1, "", ""), Count: ast.NewValueExpr(1, "", "")}, []map[string]any{{"v": 1}})
	require.Nil(t, got)
	require.True(t, xerror.Is(err, xerror.InvalidTransformLimitNegative()), err)
}

func TestSQLBoundaryJoinBeforeLimit(t *testing.T) {
	inputs := map[string]*payload.Payload{"a": budgetRowsPayload("id", 1, 2), "b": budgetRowsPayload("id", 1, 2)}
	query := Transform{SQL: "SELECT a.id AS id FROM a JOIN b ON a.id = b.id ORDER BY id LIMIT 1"}
	// Four inputs, four qualified copies, four candidates and two projections
	// are charged before LIMIT. Fail once during the join and once in projection.
	for _, limit := range []int{11, 13} {
		out, err := NewRuntime(Limits{MaxIntermediateRows: limit}).Execute(query, inputs)
		require.Nil(t, out)
		require.True(t, xerror.Is(err, ErrIntermediateRowsExceeded), err)
	}
	out, err := NewRuntime(Limits{MaxIntermediateRows: 14}).Execute(query, inputs)
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"id": 1}}, out.Rows)
}

func TestSQLBoundaryEscapedInputKey(t *testing.T) {
	// The embedded separator needs an escape byte in the unqualified copy.
	input := runtimeColumn(1)
	input["input"].Rows[0]["a\x00b"] = 2
	input["input"].ColumnNames = append(input["input"].ColumnNames, "a\x00b")
	query := Transform{SQL: "SELECT v FROM input"}
	// Input (16), qualified row (43), projected row (8).
	out, err := NewRuntime(Limits{MaxIntermediateBytes: 67}).Execute(query, input)
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"v": 1}}, out.Rows)
	out, err = NewRuntime(Limits{MaxIntermediateBytes: 66}).Execute(query, input)
	require.Nil(t, out)
	require.True(t, xerror.Is(err, ErrIntermediateBytesExceeded), err)
}
