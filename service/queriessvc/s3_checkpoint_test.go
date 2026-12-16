package queriessvc

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/s3"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestChangedS3InventoryRefusesReplay(t *testing.T) {
	cp := &pipelinerun.IncrementalCheckpointInput{
		Lookup:     pipelinerun.IncrementalCheckpointLookup{CheckpointKind: "cursor", OperationType: "s3", IncrementalCursor: "versions"},
		UpperBound: json.RawMessage(`{"cursor":"previous"}`),
	}
	file := &result.FileResult{Operation: s3.VersionChanges, VersionCursor: "current"}
	out := result.NewS3Result(file, 0, nil)
	observation, err := incrementalObservationFromResult(out, cp, time.Time{})
	require.Nil(t, observation)
	require.ErrorIs(t, err, xerror.SourceQueryInvalid())
	require.ErrorIs(t, err, ErrFileWindowChanged)
	cp.UpperBound = json.RawMessage(`{}`)
	_, err = incrementalObservationFromResult(out, cp, time.Time{})
	require.ErrorIs(t, err, xerror.SourceQueryInvalid())
	require.NotErrorIs(t, err, ErrFileWindowChanged)
	cp.UpperBound = nil
	observation, err = incrementalObservationFromResult(out, cp, time.Time{})
	require.NoError(t, err)
	require.JSONEq(t, `{"cursor":"current"}`, string(observation.ObservedUpperBound))
}
