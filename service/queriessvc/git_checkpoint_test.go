package queriessvc

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
)

func TestGitBranchCheckpoint(t *testing.T) {
	t.Parallel()
	cp := &pipelinerun.IncrementalCheckpointInput{Lookup: pipelinerun.IncrementalCheckpointLookup{CheckpointKind: "cursor", OperationType: "git", IncrementalCursor: "branch_tip"}, LowerBound: json.RawMessage(`{"cursor":"previous"}`)}
	stmt := json.RawMessage(`{"operation":"read","path":"orders.csv","format":"csv"}`)
	ctx, err := bindVersionCursor(t.Context(), cp, stmt)
	require.NoError(t, err)
	require.Equal(t, "previous", *git.BranchCursor(ctx))
	data := &result.FileResult{Operation: "read", Format: "csv", BranchCursor: "next"}
	out := result.NewGitResult(data, 0, nil)
	observation, err := incrementalObservationFromResult(out, cp, time.Time{})
	require.NoError(t, err)
	require.JSONEq(t, `{"cursor":"next"}`, string(observation.ObservedUpperBound))
	cp.Lookup.IncrementalCursor = "versions"
	_, err = incrementalObservationFromResult(out, cp, time.Time{})
	require.ErrorIs(t, err, ErrInvalidInput)
	cp.Lookup.IncrementalCursor = "branch_tip"
	data.RowCount = 1
	_, err = incrementalObservationFromResult(out, cp, time.Time{})
	require.ErrorIs(t, err, ErrInvalidInput)
	data.RowCount = 0
	cp.UpperBound = observation.ObservedUpperBound
	_, err = bindVersionCursor(t.Context(), cp, stmt)
	require.Error(t, err)
	data.BranchCursor = "changed"
	_, err = incrementalObservationFromResult(out, cp, time.Time{})
	require.ErrorIs(t, err, ErrFileWindowChanged)
	cp.UpperBound = nil
	cp.Lookup.OperationRef = "saved"
	_, err = bindVersionCursor(t.Context(), cp, stmt)
	require.Error(t, err)
}
