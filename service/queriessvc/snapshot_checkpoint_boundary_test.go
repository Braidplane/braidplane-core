package queriessvc

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/hubspot/crm"
	run "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	runtimevars "github.com/Braidplane/braidplane-core/pkg/pipeline/runtime"
	"github.com/Braidplane/braidplane-core/pkg/resourcescope"
)

func TestSnapshotCheckpointBoundaryBeforeDispatch(t *testing.T) {
	t.Parallel()
	svc := &service{}
	query := json.RawMessage(`{"statement":"{}"}`)
	for _, tc := range []struct {
		name    string
		content contractplan.OperationContent
		lookup  run.IncrementalCheckpointLookup
	}{
		{"invalid scope", contractplan.OperationContent{Data: query, ResourceScope: &resourcescope.Scope{DataSource: "other"}}, run.IncrementalCheckpointLookup{}},
		{"missing statement", contractplan.OperationContent{Data: json.RawMessage(`{}`)}, run.IncrementalCheckpointLookup{}},
		{"unknown parameter", contractplan.OperationContent{Data: query, Parameters: []contractplan.OperationParameter{{Name: "cutoff", DataType: "unsupported"}}}, run.IncrementalCheckpointLookup{}},
		{"invalid capture", contractplan.OperationContent{Data: query}, run.IncrementalCheckpointLookup{OperationType: "mongodb", CheckpointKind: "cursor"}},
		{"wrong company operation", contractplan.OperationContent{Data: query}, run.IncrementalCheckpointLookup{OperationType: "hubspot", CheckpointKind: "watermark"}},
		{"unbounded invoice source", contractplan.OperationContent{Data: query}, run.IncrementalCheckpointLookup{OperationType: "stripe"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const lower = `{"value":"2026-04-01T00:00:00Z"}`
			cp := &run.IncrementalCheckpointInput{Lookup: tc.lookup, LowerBound: json.RawMessage(lower)}
			out, obs, err := svc.ExecuteSnapshot(t.Context(), "acme", "source", tc.content, nil, cp)
			require.Error(t, err)
			require.Nil(t, out)
			require.Nil(t, obs)
			require.Equal(t, &run.IncrementalCheckpointInput{Lookup: tc.lookup, LowerBound: json.RawMessage(lower)}, cp)
		})
	}
}

func TestSnapshotCheckpointBoundaryCompanyWindows(t *testing.T) {
	t.Parallel()
	const start = "2026-04-01T00:00:00Z"
	const cutoff = `{"value":"2026-04-02T00:00:00Z"}`
	const previous = `{"value":"2026-04-01T12:00:00Z"}`
	ctx := runtimevars.WithExecutionContext(t.Context(), runtimevars.ExecutionContext{At: time.Date(2026, 4, 2, 0, 0, 0, 0, time.UTC)})
	for _, tc := range []struct {
		name, from, lookback, lower, upper string
		retained, explicitEnd              bool
	}{
		{"authored end", start, "1s", previous, "", false, true},
		{"fractional millisecond", start, "1us", previous, "", false, false},
		{"unpinned upper", start, "1s", previous, cutoff, false, false},
		{"no time elapsed", start, "1s", cutoff, "", false, false},
		{"initial after cutoff", "2026-04-03T00:00:00Z", "1s", "", "", false, false},
		{"ambiguous recovery start", start, "1s", `{"value":"2026-04-01T00:00:00Z","cursor":"other"}`, cutoff, true, false},
		{"missing recovery end", start, "1s", previous, "", true, false},
		{"reversed recovery", start, "1s", cutoff, previous, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			op := map[string]any{"type": "hubspot", "operation": "company_changes", "object_type": "companies", "modified_from": tc.from}
			if tc.explicitEnd {
				op["modified_before"] = start
			}
			cp := &run.IncrementalCheckpointInput{Lookup: run.IncrementalCheckpointLookup{OperationType: "hubspot", CheckpointKind: "watermark", IncrementalField: crm.CompanyModifiedField, IncrementalLookback: tc.lookback}, LowerBound: json.RawMessage(tc.lower), UpperBound: json.RawMessage(tc.upper)}
			if tc.retained {
				cp.Window = &run.IncrementalSourceWindow{}
			}
			out, obs, err := (&service{}).ExecuteInlineIncremental(ctx, "acme", "crm", op, nil, cp)
			require.Error(t, err)
			require.Nil(t, out)
			require.Nil(t, obs)
			require.Equal(t, tc.lower, string(cp.LowerBound))
			require.Equal(t, tc.upper, string(cp.UpperBound))
		})
	}
}

func TestSnapshotCheckpointBoundaryInlineErrors(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		op map[string]any
		cp *run.IncrementalCheckpointInput
	}{
		{nil, nil},
		{map[string]any{"type": "stripe"}, &run.IncrementalCheckpointInput{Lookup: run.IncrementalCheckpointLookup{OperationType: "stripe"}}},
	} {
		out, obs, err := (&service{}).ExecuteInlineIncremental(t.Context(), "acme", "billing", tc.op, nil, tc.cp)
		require.Error(t, err)
		require.Nil(t, out)
		require.Nil(t, obs)
	}
}
