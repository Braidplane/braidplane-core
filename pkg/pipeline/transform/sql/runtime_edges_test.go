package sql

import (
	"encoding/json"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/model"
	pipepayload "github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func runtimeColumn(values ...any) map[string]*pipepayload.Payload {
	rows := make([]map[string]any, len(values))
	for i, value := range values {
		rows[i] = map[string]any{"v": value}
	}
	return map[string]*pipepayload.Payload{"input": runtimeRowsPayload([]string{"v"}, len(rows), rows)}
}

func TestSQLRuntimeSparseAggregates(t *testing.T) {
	t.Parallel()
	const query = "SELECT COUNT(*) AS n, COUNT(v) AS present, COUNT(DISTINCT v) AS unique_n, " +
		"SUM(v) AS total, AVG(v) AS mean_v, MIN(v) AS lo, MAX(v) AS hi FROM input"
	for _, tc := range []struct {
		name                string
		values              []any
		present, distinct   int64
		total, mean, lo, hi any
	}{
		{name: "empty"},
		{name: "all null", values: []any{nil, nil}},
		{"duplicates and null", []any{2, nil, 4, 1, 1}, 4, 3, int64(8), int64(2), int64(1), int64(4)},
		{"fractional", []any{1.5, 2.25}, 2, 2, 3.75, 1.875, 1.5, 2.25},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inputs := runtimeColumn(tc.values...)
			out, err := NewRuntime().Execute(Transform{SQL: query}, inputs)
			require.NoError(t, err)
			require.Equal(t, []map[string]any{{
				"n": int64(len(tc.values)), "present": tc.present, "unique_n": tc.distinct,
				"total": tc.total, "mean_v": tc.mean, "lo": tc.lo, "hi": tc.hi,
			}}, out.Rows)
		})
	}
	inputs := runtimeColumn("3", nil, "5")
	delete(inputs["input"].Rows[1], "v")
	out, err := NewRuntime().Execute(Transform{SQL: "SELECT SUM(CAST(v AS SIGNED)) AS total FROM input"}, inputs)
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"total": int64(8)}}, out.Rows)
}

func TestSQLRuntimeEmptyGroups(t *testing.T) {
	t.Parallel()
	for _, inputs := range []map[string]*pipepayload.Payload{runtimeColumn(), runtimeColumn(nil, nil)} {
		out, err := NewRuntime().Execute(Transform{SQL: "SELECT v, COUNT(*) AS n FROM input WHERE v IS NOT NULL GROUP BY v"}, inputs)
		require.NoError(t, err)
		require.Empty(t, out.Rows)
		require.Equal(t, []string{"v", "n"}, out.ColumnNames)
	}
}

func TestSQLRuntimeAggregateFailures(t *testing.T) {
	t.Parallel()
	for _, fn := range []string{"sum", "avg", "min", "max"} {
		for _, arg := range []string{"v", "CAST(v AS SIGNED)"} {
			query := "SELECT " + fn + "(" + arg + ") AS result FROM input"
			t.Run(query, func(t *testing.T) {
				out, err := NewRuntime().Execute(Transform{SQL: query}, runtimeColumn("1", "bad"))
				require.Nil(t, out)
				require.ErrorContains(t, err, fn+" field")
				if arg == "v" {
					require.ErrorIs(t, err, ErrNumericConversion)
				}
			})
		}
	}
}

func TestSQLRuntimeLimit(t *testing.T) {
	t.Parallel()
	inputs := runtimeColumn(3, 1, 2)
	for _, tc := range []struct {
		limit   string
		want    []map[string]any
		failure string
	}{
		{"0", []map[string]any{}, ""},
		{"1 OFFSET 1", []map[string]any{{"v": 2}}, ""},
		{"1, 100", []map[string]any{{"v": 2}, {"v": 3}}, ""},
		{"1 OFFSET 3", []map[string]any{}, ""},
		{"1 OFFSET 4", []map[string]any{}, ""},
		{"-1", nil, "parse transform sql"},
		{"1.5", nil, "parse transform sql"},
		{"18446744073709551615", nil, "parse LIMIT count"},
		{"1 OFFSET 18446744073709551615", nil, "parse LIMIT offset"},
	} {
		t.Run(tc.limit, func(t *testing.T) {
			out, err := NewRuntime().Execute(Transform{SQL: "SELECT v FROM input ORDER BY v LIMIT " + tc.limit}, inputs)
			if tc.failure != "" {
				require.ErrorContains(t, err, tc.failure)
				require.Nil(t, out)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, out.Rows)
			require.Equal(t, len(tc.want), out.RowCount)
		})
	}
}

func TestSQLRuntimeBooleanFilter(t *testing.T) {
	t.Parallel()
	truthy := []any{
		true, " True ", "1", -1, int8(1), int16(2), int32(3), int64(4),
		uint(5), uint8(6), uint16(7), uint32(8), uint64(9), float32(-0.5), float64(0.25), json.Number("1e-2"),
	}
	falsy := []any{
		false, " FALSE ", "0", " ", 0, int8(0), int16(0), int32(0), int64(0),
		uint(0), uint8(0), uint16(0), uint32(0), uint64(0), float32(0), float64(0), json.Number("0.0"),
	}
	inputs := runtimeColumn(append(append([]any{nil}, truthy...), falsy...)...)
	for condition, want := range map[string][]any{"v": truthy, "NOT v": falsy} {
		out, err := NewRuntime().Execute(Transform{SQL: "SELECT v FROM input WHERE " + condition}, inputs)
		require.NoError(t, err)
		require.Equal(t, runtimeColumn(want...)["input"].Rows, out.Rows)
	}
	for _, bad := range []any{"yes", []any{true}, json.Number("1e400")} {
		out, err := NewRuntime().Execute(Transform{SQL: "SELECT v FROM input WHERE v"}, runtimeColumn(true, bad))
		require.Nil(t, out)
		require.ErrorContains(t, err, "coerce WHERE expression to boolean")
	}
}

func TestSQLRuntimeMissingInput(t *testing.T) {
	t.Parallel()
	for _, inputs := range []map[string]*pipepayload.Payload{nil, {"input": nil}} {
		out, err := NewRuntime().Execute(Transform{SQL: "SELECT v FROM input"}, inputs)
		require.Nil(t, out)
		require.ErrorIs(t, err, xerror.UnexpectedUpstreamResultRequired())
	}
	out, err := NewRuntime().Execute(Transform{SQL: "SELECT v FROM absent"}, runtimeColumn(1))
	require.Nil(t, out)
	require.ErrorContains(t, err, "unknown transform input")
}

func TestSQLRuntimeInterruptedQueries(t *testing.T) {
	t.Parallel()

	small := runtimeColumn(2, 1)
	small["lookup_rows"] = budgetRowsPayload("id", 1)
	indexed := runtimeColumn(5, 4, 3, 2, 1)
	indexed["lookup_rows"] = budgetRowsPayload("id", 1, 2, 3, 4, 5)
	for _, tc := range []struct {
		name, query string
		inputs      map[string]*pipepayload.Payload
		kind        model.TransformOutputKind
	}{
		{"grouped", "WITH recent AS (SELECT v FROM input WHERE v > 0) " +
			"SELECT v, COUNT(v) AS n, COUNT(DISTINCT v) AS d, SUM(v) AS total, AVG(v) AS mean_v FROM recent " +
			"GROUP BY v HAVING COUNT(*) > 0 ORDER BY v LIMIT 2", small, model.TransformOutputKindRows},
		{"missing match", "SELECT i.v AS v, l.id AS id FROM input i LEFT JOIN lookup_rows l ON i.v = l.id ORDER BY v", small, model.TransformOutputKindCSV},
		{"window", "SELECT v, ROW_NUMBER() OVER (ORDER BY v) AS rn FROM input ORDER BY rn LIMIT 2", small, model.TransformOutputKindRows},
		{"union", "SELECT v FROM input UNION ALL SELECT id AS v FROM lookup_rows ORDER BY v LIMIT 2", small, model.TransformOutputKindRows},
		{"conditional", "SELECT CASE WHEN NOT (v < 1 OR v IS NULL) AND v <= 2 THEN COALESCE(NULLIF(v,1),0) END AS n FROM input", small, model.TransformOutputKindRows},
		{"indexed join", "SELECT i.v AS v FROM input i JOIN lookup_rows l ON (l.id = i.v) AND i.v > 0 ORDER BY v LIMIT 2", indexed, model.TransformOutputKindRows},
		{"decimal", "SELECT SUM(CAST(v AS DECIMAL(12,2))) AS total, AVG(CAST(v AS DECIMAL(12,2))) AS mean_v FROM input GROUP BY v", small, model.TransformOutputKindRows},
		{"nested", "SELECT JSON_OBJECT('values',JSON_ARRAY(v)) AS doc FROM input", small, model.TransformOutputKindJSON},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inputs := tc.inputs
			runtime := NewRuntime()
			transform := Transform{SQL: tc.query, OutputKind: tc.kind}
			// Discover the checkpoints on a successful run so the test doesn't depend on their exact count.
			ctx := newInterruptAfterChecksContext(math.MaxInt64)
			want, err := runtime.ExecuteContext(ctx, transform, inputs)
			require.NoError(t, err)
			require.Equal(t, 2, want.RowCount)
			require.Positive(t, ctx.checks.Load())
			for i := int64(1); i <= ctx.checks.Load(); i++ {
				out, err := runtime.ExecuteContext(newInterruptAfterChecksContext(i), transform, inputs)
				require.ErrorIs(t, err, ErrExecutionBudgetInterrupted, "checkpoint %d", i)
				require.Nil(t, out)
			}
			got, err := runtime.Execute(transform, inputs)
			require.NoError(t, err)
			require.Equal(t, want, got)
		})
	}
}

func TestSQLRuntimeJSONPaths(t *testing.T) {
	t.Parallel()
	const doc = `{"items":[{"id":7}]}`
	for _, tc := range []struct{ value, path, failure string }{
		{"{", "$", "parse json value"},
		{"{} []", "$", "expected one JSON value"},
		{doc, "items", "must start"},
		{doc, "$..id", "empty object key"},
		{doc, "$[", "unterminated index"},
		{doc, "$[x]", "is invalid"},
		{doc, "$!", "unsupported token"},
		{doc, "$.other", "not found"},
		{doc, "$.items.id", "expected object"},
		{doc, "$[0]", "expected array"},
		{doc, "$.items[-1]", "out of bounds"},
		{doc, "$.items[1]", "out of bounds"},
	} {
		t.Run(tc.failure+tc.path, func(t *testing.T) {
			out, err := NewRuntime().Execute(Transform{SQL: "SELECT JSON_EXTRACT(v, '" + tc.path + "') AS result FROM input"}, runtimeColumn(tc.value))
			require.ErrorContains(t, err, tc.failure)
			require.Nil(t, out)
		})
	}
	out, err := NewRuntime().Execute(Transform{SQL: "SELECT JSON_EXTRACT(v, '$') AS doc, JSON_EXTRACT(v, '$.items[0].id') AS id FROM input"}, runtimeColumn(doc))
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"doc": map[string]any{"items": []any{map[string]any{"id": json.Number("7")}}}, "id": json.Number("7")}}, out.Rows)
}

func TestSQLRuntimeMissingFields(t *testing.T) {
	t.Parallel()
	inputs := runtimeColumn(1, nil)
	delete(inputs["input"].Rows[1], "v")
	for _, query := range []string{
		"SELECT v FROM input",
		"SELECT COUNT(*) AS n FROM input GROUP BY v",
		"SELECT 1 AS n FROM input WHERE v IS NULL",
		"SELECT 1 AS n FROM input WHERE 1 = v",
		"SELECT 1 AS n FROM input WHERE NOT v",
		"SELECT 1 AS n FROM input WHERE 1 = 1 AND v = 1",
		"SELECT 1 AS n FROM input WHERE 1 = 0 OR v = 1",
		"SELECT CASE WHEN v > 0 THEN 1 END AS n FROM input",
		"SELECT JSON_EXTRACT(v,'$') AS n FROM input",
	} {
		t.Run(query, func(t *testing.T) {
			out, err := NewRuntime().Execute(Transform{SQL: query}, inputs)
			require.Nil(t, out)
			require.ErrorIs(t, err, ErrRuntimeProjectionFieldNotFound)
		})
	}
}

func TestSQLRuntimeAggregateRange(t *testing.T) {
	t.Parallel()
	for _, fn := range []string{"SUM", "AVG"} {
		for _, values := range [][]any{
			{uint64(math.MaxUint64), 1},
			{math.MaxFloat64, math.MaxFloat64},
			{int64(1<<53 + 1), 0.5},
			{0.5, int64(1<<53 + 1)},
		} {
			out, err := NewRuntime().Execute(Transform{SQL: "SELECT " + fn + "(v) AS n FROM input"}, runtimeColumn(values...))
			require.Nil(t, out)
			require.ErrorIs(t, err, ErrNumericConversion)
		}
	}
	out, err := NewRuntime().Execute(Transform{SQL: "SELECT SUM(v) AS n FROM input"}, runtimeColumn(int64(math.MaxInt64), 1))
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"n": uint64(1 << 63)}}, out.Rows)
}

func TestSQLRuntimeInvalidBudgets(t *testing.T) {
	t.Parallel()
	inputs := runtimeColumn(1)
	for _, limits := range []Limits{
		{MaxWork: -1},
		{MaxIntermediateRows: -1},
		{MaxIntermediateBytes: -1},
		{MaxOutputRows: -1},
		{MaxOutputBytes: -1},
		{MaxDepth: -1},
		{Timeout: -1},
	} {
		runtime := NewRuntime(limits)
		require.ErrorIs(t, runtime.ValidateInputContext(t.Context(), inputs["input"], nil), ErrInvalidRuntimeLimits)
		out, err := runtime.Execute(Transform{SQL: "SELECT v FROM input LIMIT 1"}, inputs)
		require.Nil(t, out)
		require.ErrorIs(t, err, ErrInvalidRuntimeLimits)
	}
}

func TestSQLRuntimeAmbiguousAggregateFields(t *testing.T) {
	t.Parallel()
	inputs := runtimeColumn(1)
	inputs["other"] = budgetRowsPayload("v", 1)
	for _, expr := range []string{"COUNT(v)", "COUNT(DISTINCT v)", "SUM(v)", "AVG(CAST(v AS SIGNED))", "MIN(v)"} {
		t.Run(expr, func(t *testing.T) {
			out, err := NewRuntime().Execute(Transform{SQL: "SELECT " + expr + " AS n FROM input JOIN other ON input.v = other.v"}, inputs)
			require.Nil(t, out)
			require.ErrorIs(t, err, ErrRuntimeProjectionFieldNotFound)
			require.ErrorContains(t, err, "ambiguous")
		})
	}
}

func TestSQLRuntimeInputValidation(t *testing.T) {
	t.Parallel()
	runtime := NewRuntime()
	require.ErrorIs(t, runtime.ValidateInputContext(t.Context(), nil, nil), xerror.UnexpectedUpstreamResultRequired())
	contract := &pipepayload.Contract{
		Representation: model.ContractRepresentationCSV,
		Fields:         []pipepayload.ContractField{{Name: "v", Required: true, Type: model.ContractFieldTypeValueInteger}},
	}
	csv := &pipepayload.Payload{Representation: model.ContractRepresentationCSV, CSV: "v\n1\n2\n"}
	require.NoError(t, runtime.ValidateInputContext(t.Context(), csv, contract))
	csv.CSV = "v\n1\nbad\n"
	require.ErrorIs(t, runtime.ValidateInputContext(t.Context(), csv, contract), xerror.TransformInputContractViolation())
	for _, input := range []*pipepayload.Payload{
		runtimeColumn(1)["input"],
		{Representation: model.ContractRepresentationCSV, CSV: "v\n1\n"},
		{Representation: model.ContractRepresentationJSON, Document: json.RawMessage(`[{"v":1}]`)},
	} {
		out, err := NewRuntime(Limits{MaxIntermediateBytes: 1}).Execute(Transform{SQL: "SELECT COUNT(*) AS n FROM input"}, map[string]*pipepayload.Payload{"input": input})
		require.Nil(t, out)
		require.ErrorIs(t, err, ErrIntermediateBytesExceeded)
	}
}
