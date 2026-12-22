package sql

import (
	"encoding/json"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/decimal"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestSQLBoundaryFractionalResults(t *testing.T) {
	out, err := NewRuntime().Execute(Transform{SQL: "SELECT v - 1 AS difference, v * 3 AS product, v / 2 AS quotient FROM input"}, runtimeColumn(1.5, nil))
	require.NoError(t, err)
	require.Equal(t, []map[string]any{
		{"difference": 0.5, "product": 4.5, "quotient": 0.75},
		{"difference": nil, "product": nil, "quotient": nil},
	}, out.Rows)
}

func TestSQLBoundaryOperandFailures(t *testing.T) {
	for _, tc := range []struct {
		query  string
		value  any
		want   error
		detail string
	}{
		{"SELECT v * 2 AS n FROM input", math.MaxFloat64, ErrNumericConversion, "finite float64"},
		{"SELECT 1 + v AS n FROM input", "invalid", ErrNumericConversion, "right operand"},
		{"SELECT v + 1 AS n FROM input", "1e309", ErrNumericConversion, "exponent"},
		{"SELECT v FROM input WHERE 1 = v", "1e309", ErrNumericConversion, "exponent"},
		{"SELECT v FROM input WHERE 1 < v", "1e309", ErrNumericConversion, "exponent"},
		{"SELECT v FROM input WHERE v = 1.25", json.Number("0.5"), decimal.ErrConversion, "fractional operand"},
		{"SELECT v FROM input WHERE 1.25 < v", false, decimal.ErrConversion, "explicit decimal cast"},
		{"SELECT v + 1.25 AS n FROM input", false, decimal.ErrConversion, "explicit decimal cast"},
		{"SELECT MAX(v) AS n FROM input", "invalid", ErrNumericConversion, "max field"},
	} {
		t.Run(tc.query, func(t *testing.T) {
			out, err := NewRuntime().Execute(Transform{SQL: tc.query}, runtimeColumn(tc.value))
			require.Nil(t, out)
			require.ErrorContains(t, err, tc.detail)
			require.True(t, xerror.Is(err, tc.want), err)
		})
	}
}

func TestSQLBoundaryHavingRebindsFunctionArguments(t *testing.T) {
	const query = "SELECT v, COUNT(*) AS n FROM input GROUP BY v HAVING LOWER(v) = 'a' AND n = 2"
	out, err := NewRuntime().Execute(Transform{SQL: query}, runtimeColumn("B", "A", "B", "A", "a"))
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"v": "A", "n": int64(2)}}, out.Rows)
}

func TestSQLBoundaryWindowPartitions(t *testing.T) {
	const query = "SELECT id, ROW_NUMBER() OVER (PARTITION BY v ORDER BY id DESC) AS rn FROM input ORDER BY id"
	instant := time.Date(2025, 1, 1, 0, 0, 0, 1, time.UTC)
	one, err := decimal.Parse("1.00")
	require.NoError(t, err)
	rows := []map[string]any{
		{"id": 1, "v": instant},
		{"id": 2, "v": instant.In(time.FixedZone("east", 3600))},
		{"id": 3, "v": one},
		{"id": 4, "v": int64(1)},
		{"id": 5, "v": "1"},
	}
	out, err := NewRuntime().Execute(Transform{SQL: query}, map[string]*payload.Payload{"input": runtimeRowsPayload([]string{"id", "v"}, len(rows), rows)})
	require.NoError(t, err)
	require.Equal(t, []map[string]any{
		{"id": 1, "rn": int64(2)},
		{"id": 2, "rn": int64(1)},
		{"id": 3, "rn": int64(2)},
		{"id": 4, "rn": int64(1)},
		{"id": 5, "rn": int64(1)},
	}, out.Rows)
}

func TestSQLBoundaryWindowRejections(t *testing.T) {
	for _, tc := range []struct {
		query  string
		value  any
		want   error
		detail string
	}{
		{"SELECT ROW_NUMBER() OVER (PARTITION BY v ORDER BY v) AS rn FROM input", true, ErrFeatureNotAllowed, "boolean partition"},
		{"SELECT ROW_NUMBER() OVER (PARTITION BY v ORDER BY v) AS rn FROM input", []any{1}, ErrFeatureNotAllowed, "partition key type"},
		{"SELECT ROW_NUMBER() OVER (PARTITION BY missing ORDER BY v) AS rn FROM input", 1, ErrRuntimeProjectionFieldNotFound, "missing"},
		{"SELECT SUM(v) AS total, ROW_NUMBER() OVER (ORDER BY v) AS rn FROM input", 1, ErrFeatureNotAllowed, "after aggregation"},
	} {
		out, err := NewRuntime().Execute(Transform{SQL: tc.query}, runtimeColumn(tc.value))
		require.Nil(t, out)
		require.ErrorContains(t, err, tc.detail)
		require.True(t, xerror.Is(err, tc.want), err)
	}
}

func TestSQLBoundaryPredicateRejections(t *testing.T) {
	for _, tc := range []struct {
		query  string
		want   error
		detail string
	}{
		{"SELECT COUNT(*) AS n FROM input HAVING n IN (1, 2)", ErrFeatureNotAllowed, "unsupported HAVING expression"},
		{"SELECT v FROM input WHERE v + 1", ErrRuntimeWhereExpressionUnsupported, "unsupported binary WHERE operator"},
		{"SELECT v FROM input WHERE -v", ErrRuntimeWhereExpressionUnsupported, "unsupported unary WHERE operator"},
		{"SELECT -missing AS n FROM input", ErrRuntimeProjectionFieldNotFound, "missing"},
	} {
		out, err := NewRuntime().Execute(Transform{SQL: tc.query}, runtimeColumn(1))
		require.Nil(t, out, tc.query)
		require.ErrorContains(t, err, tc.detail, tc.query)
		require.True(t, xerror.Is(err, tc.want), err)
	}
}

func TestSQLBoundaryUnaryDecimalNull(t *testing.T) {
	one, err := decimal.Parse("1.00")
	require.NoError(t, err)
	out, err := NewRuntime().Execute(Transform{SQL: "SELECT +v AS n FROM input"}, runtimeColumn(one, nil))
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"n": one}, {"n": nil}}, out.Rows)
}

func TestSQLBoundaryNestedJSONExtraction(t *testing.T) {
	out, err := NewRuntime().Execute(Transform{SQL: "SELECT JSON_EXTRACT(JSON_OBJECT('items', JSON_ARRAY(v)), '$.items[0]') AS item FROM input"}, runtimeColumn("red"))
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"item": "red"}}, out.Rows)
}

func TestSQLBoundaryAggregatePrecision(t *testing.T) {
	one, err := decimal.Parse("1.00")
	require.NoError(t, err)
	out, err := NewRuntime().Execute(Transform{SQL: "SELECT MIN(v) AS n FROM input"}, runtimeColumn(one, json.Number("0.5")))
	require.Nil(t, out)
	require.True(t, xerror.Is(err, decimal.ErrConversion), err)
	require.ErrorContains(t, err, "fractional operand")

	// The sum fits in int64 but cannot be converted exactly for fractional division.
	out, err = NewRuntime().Execute(Transform{SQL: "SELECT AVG(v) AS n FROM input"}, runtimeColumn(int64(1)<<53, 1))
	require.Nil(t, out)
	require.True(t, xerror.Is(err, ErrNumericConversion), err)
	require.ErrorContains(t, err, "lose integer precision")
}
