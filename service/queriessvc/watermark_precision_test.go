package queriessvc

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/stretchr/testify/require"
)

func TestObserveExactNumericWatermark(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		low, high any
		want      string
	}{
		{"integer", int64(9007199254740992), int64(9007199254740993), `{"value":9007199254740993}`},
		{"unsigned", uint64(18446744073709551614), uint64(18446744073709551615), `{"value":18446744073709551615}`},
		{"numeric text", "9007199254740992", "9007199254740993", `{"value":"9007199254740993"}`},
		{"decimal", json.Number("9007199254740993.0001"), json.Number("9007199254740993.0002"), `{"value":9007199254740993.0002}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, pair := range [][]any{{tc.low, tc.high}, {tc.high, tc.low}} {
				cp := incrementalObservationTestCheckpoint("watermark")
				cp.Lookup.IncrementalField = "sequence"
				output := result.NewSQLResult("snowflake", &result.SQLResult{Rows: []map[string]any{{"sequence": pair[0]}, {"sequence": pair[1]}}, RowCount: 2}, 0, nil)
				obs, err := incrementalObservationFromResult(output, cp, time.Now())
				require.NoError(t, err)
				require.Equal(t, tc.want, string(obs.ObservedUpperBound))
			}
		})
	}
}

func TestWatermarkComparisonPreservesOtherOrdering(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ low, high any }{
		{int64(9007199254740992), " 9007199254740993 "},
		{json.Number("-9007199254740993"), int64(-9007199254740992)},
		{float64(9007199254740992), uint64(9007199254740993)},
		{"2026-01-02T03:00:00+02:00", "2026-01-02T02:00:00Z"},
		{"alpha", "beta"},
		{"09", "10"},
	} {
		require.Negative(t, compareIncrementalValues(tc.low, tc.high))
		require.Positive(t, compareIncrementalValues(tc.high, tc.low))
	}
	require.Zero(t, compareIncrementalValues(json.Number("1.2e1"), "12.00"))
}
