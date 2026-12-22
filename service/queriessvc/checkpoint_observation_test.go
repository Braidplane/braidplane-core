package queriessvc

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	run "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
)

func TestCheckpointObservationSparseBatches(t *testing.T) {
	t.Parallel()
	const lower = `{"value":7}`
	for _, tc := range []struct {
		name string
		rows []map[string]any
		want string
	}{
		{"empty", nil, lower},
		{"missing and null", []map[string]any{{}, {"seq": nil}}, lower},
		{"mixed", []map[string]any{{"seq": 10}, {}, {"seq": nil}, {"seq": 9}}, `{"value":10}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := len(tc.rows)
			for _, out := range []*result.ExecutionResult{
				result.NewObjectRowsResult("hubspot", &result.ObjectRowsResult{Rows: tc.rows, RowCount: n}, 0, nil),
				result.NewS3Result(&result.FileResult{Rows: tc.rows, RowCount: n}, 0, nil),
			} {
				cp := &run.IncrementalCheckpointInput{LowerBound: json.RawMessage(lower)}
				cp.Lookup.CheckpointKind = "watermark"
				cp.Lookup.IncrementalField = "seq"
				obs, err := incrementalObservationFromResult(out, cp, time.Time{})
				require.NoError(t, err)
				require.JSONEq(t, tc.want, string(obs.ObservedUpperBound))
				require.JSONEq(t, fmt.Sprintf(`{"record_count":%d}`, n), string(obs.DisplayMetadata))
				obs.ObservedUpperBound[0] = '!'
				obs.ObservedLowerBound[0] = '!'
				require.Equal(t, lower, string(cp.LowerBound))
			}
		})
	}
}

func TestCheckpointObservationMixedNumericOrdering(t *testing.T) {
	t.Parallel()
	// A non-decimal float token forces legacy ordering across driver types.
	for _, v := range []any{int(10), int8(10), int16(10), int32(10), int64(10), uint(10), uint8(10), uint16(10), uint32(10), uint64(10), float32(10), float64(10), json.Number("10")} {
		require.Positive(t, compareIncrementalValues(v, "0x1p3"), "%T", v)
		require.Zero(t, compareIncrementalValues(v, "0x1.4p3"), "%T", v)
	}
	require.Positive(t, compareIncrementalValues(time.Date(2026, 1, 1, 0, 0, 1, 0, time.UTC), "2026-01-01T01:00:00+01:00"))
}

func TestCheckpointObservationRejectsIncompleteOutput(t *testing.T) {
	t.Parallel()
	sql := result.NewSQLResult("postgres", &result.SQLResult{}, 0, nil)
	cursor := run.IncrementalCheckpointLookup{CheckpointKind: "cursor", IncrementalCursor: "paging.next"}
	watermark := run.IncrementalCheckpointLookup{CheckpointKind: "watermark", IncrementalField: "updated"}
	http := func(status int, body string) *result.ExecutionResult {
		return result.NewHTTPResult(&result.HTTPResult{StatusCode: status, Body: json.RawMessage(body)}, 0, nil)
	}
	valid := http(200, `[{"updated":"2026-01-01T00:00:00Z"}]`)
	for _, tc := range []struct {
		name         string
		out          *result.ExecutionResult
		lookup       run.IncrementalCheckpointLookup
		lower, upper string
	}{
		{"missing result", nil, cursor, "", ""},
		{"unknown mode", sql, run.IncrementalCheckpointLookup{}, "", ""},
		{"blank field", sql, run.IncrementalCheckpointLookup{CheckpointKind: "watermark"}, "", ""},
		{"blank cursor", sql, run.IncrementalCheckpointLookup{CheckpointKind: "cursor"}, "", ""},
		{"sql cursor", sql, cursor, "", ""},
		{"truncated page", http(200, `{"paging":`), cursor, "", ""},
		{"failed response", http(503, `[]`), watermark, "", ""},
		{"wrong upper type", valid, watermark, "", `{"value":123}`},
		{"wrong lower type", valid, watermark, `{"value":123}`, ""},
		{"invalid lower time", valid, watermark, `{"value":"yesterday"}`, ""},
		{"interrupted write", result.NewFTPResult(&result.FileResult{RowCount: 1}, 0, context.Canceled), watermark, "", ""},
		{"nonfinite watermark", result.NewSQLResult("postgres", &result.SQLResult{Rows: []map[string]any{{"updated": math.NaN()}}, RowCount: 1}, 0, nil), watermark, "", ""},
		{"missing resume token", result.NewMongoDBResult(&result.MongoDBResult{}, 0, nil), run.IncrementalCheckpointLookup{OperationType: "mongodb", CheckpointKind: "cursor", IncrementalCursor: "resume_token"}, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cp := &run.IncrementalCheckpointInput{Lookup: tc.lookup, LowerBound: json.RawMessage(tc.lower), UpperBound: json.RawMessage(tc.upper)}
			obs, err := incrementalObservationFromResult(tc.out, cp, time.Time{})
			require.Error(t, err)
			require.Nil(t, obs)
			require.Equal(t, tc.lower, string(cp.LowerBound))
			require.Equal(t, tc.upper, string(cp.UpperBound))
		})
	}
	obs, err := incrementalObservationFromResult(sql, nil, time.Time{})
	require.ErrorIs(t, err, ErrInvalidInput)
	require.Nil(t, obs)
}

func TestCheckpointObservationTerminalPage(t *testing.T) {
	t.Parallel()
	cp := &run.IncrementalCheckpointInput{LowerBound: json.RawMessage(`{"cursor":"previous"}`)}
	cp.Lookup.CheckpointKind = "cursor"
	cp.Lookup.IncrementalCursor = "paging.next"
	out := result.NewHTTPResult(&result.HTTPResult{StatusCode: 200, Body: json.RawMessage(`{"paging":null}`)}, 0, nil)
	obs, err := incrementalObservationFromResult(out, cp, time.Time{})
	require.NoError(t, err)
	require.Equal(t, cp.LowerBound, obs.ObservedUpperBound)
}

func TestCheckpointObservationRuntimeBindings(t *testing.T) {
	t.Parallel()
	values, err := withIncrementalParamValues(nil, nil)
	require.NoError(t, err)
	for _, prefix := range []string{"runtime.incremental.lower_bound", "runtime.incremental.upper_bound"} {
		for _, suffix := range []string{"", ".value", ".cursor"} {
			require.Contains(t, values, prefix+suffix)
			require.Nil(t, values[prefix+suffix])
		}
	}
	values, err = withIncrementalParamValues(nil, &run.IncrementalCheckpointInput{LowerBound: json.RawMessage("legacy-token")})
	require.NoError(t, err)
	for _, suffix := range []string{"", ".value", ".cursor"} {
		require.Equal(t, "legacy-token", values["runtime.incremental.lower_bound"+suffix])
	}
}
