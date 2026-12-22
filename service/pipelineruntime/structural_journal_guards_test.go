package pipelineruntime

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestStructuralJournalPersistsDistinctFailureReasons(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cause  error
		status pipelinerun.CheckStatus
		reason string
	}{
		{"unsupported", &payload.StructuralError{Code: payload.StructureUnsupported}, pipelinerun.CheckStatusUnavailable, "evaluator_unavailable"},
		{"ambiguous", &payload.StructuralError{Code: payload.StructureAmbiguous}, pipelinerun.CheckStatusError, "evaluation_error"},
		{"dependency", xerror.ConnectionFailed(xerror.DataSource), pipelinerun.CheckStatusError, "evaluation_error"},
		{"wrong type", &payload.StructuralError{Code: payload.StructureType}, pipelinerun.CheckStatusFailed, "contract_violation"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := checkTestRequest(t)
			store, saved := durableCheckStore(t, nil)
			runner := checkTestRunner(t, store, &fakeSinkRuntime{})
			timeline := pipelinerun.RunTimeline{RunSlug: req.RunSlug, Status: "running"}
			journal, err := newCheckJournal(runner, req, req.Pipeline, nil, &timeline, time.Now(), runtimeSecretRedactor{})
			require.NoError(t, err)
			source := transformStepResultWithPayload(&payload.Payload{Representation: model.ContractRepresentationRows, Rows: []map[string]any{{"id": "wrong"}}})
			err = journal.evaluate(t.Context(), "project", "step", "producer_output", "", source, func() error { return tc.cause })
			require.ErrorIs(t, err, tc.cause)
			require.Len(t, *saved, 2)
			var durable pipelinerun.RunTimeline
			require.NoError(t, json.Unmarshal((*saved)[1], &durable))
			check := durable.StructuralChecks[2]
			require.Equal(t, "producer_output", check.Phase)
			require.Equal(t, tc.status, check.Status)
			require.Equal(t, tc.reason, check.ReasonCode)
			if tc.status == pipelinerun.CheckStatusUnavailable {
				require.Nil(t, check.Evidence)
				require.Empty(t, check.EvidenceDigest)
			} else {
				require.NotNil(t, check.Evidence)
				require.Equal(t, 1, check.Evidence.Rows)
				require.NotEmpty(t, check.EvidenceDigest)
			}
			if tc.status == pipelinerun.CheckStatusFailed {
				require.ErrorIs(t, err, xerror.TransformOutputContractViolation())
			}
		})
	}
}

func TestStructuralJournalPropagatesOnlyRelatedWindowBounds(t *testing.T) {
	req := checkTestRequest(t)
	req.Incremental.SourceWindows = map[slug.Slug]pipelinerun.IncrementalSourceWindow{"fetch": {}}
	timeline := pipelinerun.RunTimeline{RunSlug: req.RunSlug}
	journal, err := newCheckJournal(nil, req, req.Pipeline, nil, &timeline, time.Now(), runtimeSecretRedactor{})
	require.NoError(t, err)
	journal.observeWindow("other", &pipelinerun.IncrementalCheckpointInput{UpperBound: json.RawMessage("10")})
	journal.observeWindow("fetch", nil)
	journal.observeWindow("fetch", &pipelinerun.IncrementalCheckpointInput{LowerBound: json.RawMessage("1")})
	require.Len(t, timeline.StructuralChecks, 4)
	for _, check := range timeline.StructuralChecks {
		require.True(t, check.Window.HasLowerBound)
		require.False(t, check.Window.HasUpperBound)
	}
	journal.observeWindow("fetch", &pipelinerun.IncrementalCheckpointInput{UpperBound: json.RawMessage("10")})
	for _, check := range timeline.StructuralChecks {
		require.True(t, check.Window.HasLowerBound)
		require.True(t, check.Window.HasUpperBound)
	}
}

func TestStructuralJournalRejectsIncompletePlans(t *testing.T) {
	for _, mode := range []string{"invalid plan", "invalid operation", "duplicate step"} {
		t.Run(mode, func(t *testing.T) {
			req := checkTestRequest(t)
			ops := map[slug.Slug]contractplan.Operation{}
			switch mode {
			case "invalid plan":
				req.CompiledPlan = []byte("{")
			case "invalid operation":
				ops["fetch"] = contractplan.Operation{Content: []byte("{")}
			case "duplicate step":
				req.Pipeline.Steps = append(req.Pipeline.Steps, req.Pipeline.Steps[0])
			}
			timeline := pipelinerun.RunTimeline{}
			journal, err := newCheckJournal(nil, req, req.Pipeline, ops, &timeline, time.Now(), runtimeSecretRedactor{})
			require.Error(t, err)
			require.Nil(t, journal)
			require.Empty(t, timeline.StructuralChecks)
		})
	}
}

func TestStructuralJournalLimitsObligationsAtEachBoundary(t *testing.T) {
	for index, name := range []string{"query output", "transform input", "transform output", "sink input"} {
		t.Run(name, func(t *testing.T) {
			req := checkTestRequest(t)
			timeline := pipelinerun.RunTimeline{StructuralChecks: make([]pipelinerun.StructuralCheck, maxStructuralChecks-index)}
			journal, err := newCheckJournal(nil, req, req.Pipeline, nil, &timeline, time.Now(), runtimeSecretRedactor{})
			require.ErrorContains(t, err, "too many structural check obligations")
			require.Nil(t, journal)
			require.Len(t, timeline.StructuralChecks, maxStructuralChecks)
		})
	}
}

func TestStructuralJournalRejectsRootlessProjection(t *testing.T) {
	require.ErrorIs(t, validateProjectedBatch(&payload.Structure{}, []map[string]any{{"id": 1}}), contractplan.ErrInvalid)
}
