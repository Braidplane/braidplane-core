package pipelineruntime

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	transformsql "github.com/Braidplane/braidplane-core/pkg/pipeline/transform/sql"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

type lookupMode int

const (
	lookupRows lookupMode = iota
	lookupEmpty
	lookupFailure
)

func inputExpectationPipeline(requireNonEmpty bool) *pipelinespec.Pipeline {
	inputContract := &payload.Contract{Fields: []payload.ContractField{
		runtimeField("settlements.ref", model.ContractFieldTypeValueString),
		runtimeField("settlements.gross", model.ContractFieldTypeValueInteger),
		runtimeField("ledger.ref", model.ContractFieldTypeValueString),
		runtimeField("ledger.gross", model.ContractFieldTypeValueInteger),
	}}
	transform := &pipelinespec.TransformSpec{
		Inputs:        map[string]pipelinespec.StepInput{"settlements": {FromStep: s("settlements")}, "ledger": {FromStep: s("ledger")}},
		SQL:           "SELECT s.ref AS ref, l.gross AS expected, s.gross - l.gross AS difference FROM settlements s LEFT JOIN ledger l ON s.ref = l.ref ORDER BY ref",
		InputContract: inputContract,
		OutputKind:    model.TransformOutputKindRows,
		OutputContract: &payload.Contract{Fields: []payload.ContractField{
			{Name: "ref", Type: model.ContractFieldTypeValueString, Nullable: true},
			{Name: "expected", Type: model.ContractFieldTypeValueInteger, Nullable: true},
			{Name: "difference", Type: model.ContractFieldTypeValueNumber, Nullable: true},
		}},
	}
	if requireNonEmpty {
		transform.InputExpectations = map[string]pipelinespec.TransformInputExpectation{
			"ledger": pipelinespec.TransformInputExpectationNonEmpty,
		}
	}
	return &pipelinespec.Pipeline{
		Metadata: pipelinespec.Metadata{Slug: "settlement-join", Name: "Synthetic settlement comparison"},
		Steps: []pipelinespec.Step{
			{Kind: "query", Slug: "settlements", Query: &pipelinespec.QueryRef{DataSourceSlug: "synthetic-ledger", OperationType: "sql", OperationRef: "settlements"}},
			{Kind: "query", Slug: "ledger", Query: &pipelinespec.QueryRef{DataSourceSlug: "synthetic-ledger", OperationType: "sql", OperationRef: "ledger"}},
			{Kind: "transform", Slug: "compare", Transform: transform},
			{Kind: "sink", Slug: "publish", Sink: &pipelinespec.SinkSpec{
				Input:            &pipelinespec.StepInput{FromStep: s("compare")},
				DataSourceSlug:   "synthetic-ledger",
				OperationType:    "sql",
				OperationInline:  map[string]any{"statement": "INSERT INTO settlement_results VALUES ({{input}})"},
				IdempotencyClass: pipelinespec.SinkIdempotencyClassNaturallyIdempotent,
			}},
		},
	}
}

func TestRunnerNonEmptyInputExpectationDistinguishesEmptyLookupFromFailures(t *testing.T) {
	t.Parallel()

	settlements := []map[string]any{
		{"ref": "capture", "gross": int64(10000)},
		{"ref": "refund", "gross": int64(-1500)},
		{"ref": "unknown", "gross": int64(2500)},
	}
	mode := lookupRows
	executor := &testutil.FakeQueryExecutor{ExecuteFn: func(
		_ context.Context,
		_ slug.Slug,
		_ slug.Slug,
		query slug.Slug,
		_ map[string]any,
	) (*result.ExecutionResult, error) {
		if query == s("ledger") {
			switch mode {
			case lookupRows:
			case lookupEmpty:
				return result.NewSQLResult("postgres", &result.SQLResult{Rows: []map[string]any{}, ColumnNames: []string{"ref", "gross"}, RowCount: 0}, 1, nil), nil
			case lookupFailure:
				return nil, xerror.ConnectionFailed(xerror.DataSource)
			}
			rows := []map[string]any{{"ref": "capture", "gross": int64(10000)}, {"ref": "refund", "gross": int64(-2000)}}
			return result.NewSQLResult("postgres", &result.SQLResult{Rows: rows, ColumnNames: []string{"ref", "gross"}, RowCount: len(rows)}, 1, nil), nil
		}
		return result.NewSQLResult("postgres", &result.SQLResult{Rows: settlements, ColumnNames: []string{"ref", "gross"}, RowCount: len(settlements)}, 1, nil), nil
	}}
	schema := datasourcessvc.Schema[datasourcessvc.SQLSchemaPayload]{
		SchemaTypeValue: datasourcessvc.SchemaTypeSQL, Type: "postgres",
		Payload: datasourcessvc.SQLSchemaPayload{Tables: []datasourcessvc.SchemaTable{{
			Name: "ledger", Columns: []datasourcessvc.SchemaColumn{{Name: "ref", Type: "varchar"}, {Name: "gross", Type: "integer"}},
		}}},
	}
	store := NewNoopRunStore()
	runner := mustNewRunnerWithStore(executor, &testutil.FakeClock{NowFn: func() time.Time {
		return time.Date(2026, 10, 10, 0, 0, 0, 0, time.UTC)
	}}, store, preValidationMockService{schemas: map[slug.Slug]datasourcessvc.SchemaResult{s("synthetic-ledger"): schema}})
	sinkWrites := 0
	var destination []map[string]any
	runner.sinkRuntime = &fakeSinkRuntime{executeFn: func(_ context.Context, input *SinkRuntimeInput) error {
		sinkWrites++
		output, ok := input.SourceResult.Transform()
		require.True(t, ok)
		rows := make([]map[string]any, len(output.Rows))
		for i, row := range output.Rows {
			rows[i] = map[string]any{}
			for k, v := range row {
				rows[i][k] = v
			}
		}
		destination = rows
		return nil
	}}
	pipeline := inputExpectationPipeline(true)
	run := func(runSlug string) (*pipelinerun.RunResult, error) {
		return runner.Run(t.Context(), RunRequest{OrgSlug: s("synthetic"), ProjectSlug: s("test"), EnvironmentSlug: s("test"), RunSlug: runSlug, Pipeline: pipeline})
	}

	// First run: two reference keys satisfy the nonempty expectation, and the
	// single missing key remains an individual unmatched left-side record.
	first, err := run("run-one")
	require.NoError(t, err)
	require.Equal(t, "succeeded", first.Metadata.Status)
	require.Equal(t, 1, sinkWrites)
	require.Len(t, destination, 3)
	encoded, err := json.Marshal(destination)
	require.NoError(t, err)
	require.JSONEq(t, `[
		{"ref":"capture","expected":10000,"difference":0},
		{"ref":"refund","expected":-2000,"difference":500},
		{"ref":"unknown","expected":null,"difference":null}
	]`, string(encoded))
	previousDestination, err := json.Marshal(destination)
	require.NoError(t, err)

	// Second run: the lookup completes successfully with zero rows. The
	// expectation fails before the join and sink publication is blocked.
	mode = lookupEmpty
	second, err := run("run-two")
	require.Error(t, err)
	require.Equal(t, "failed", second.Metadata.Status)
	require.NotNil(t, second.Timeline.Failure)
	require.Equal(t, s("compare"), second.Timeline.Failure.Step)
	require.Equal(t, failureSideTransform, second.Timeline.Failure.Side)
	require.Equal(t, failureKindPlatform, second.Timeline.Failure.Kind)
	require.Equal(t, pipelinerun.FailureReasonCodeTransformInputEmpty, second.Timeline.Failure.ReasonCode)
	require.Equal(t, `Required input "ledger" for step "compare" returned zero rows from step "ledger".`, second.Timeline.Failure.Error)
	require.Contains(t, second.Timeline.Failure.ActionHint, "completed successfully with zero rows")
	require.Contains(t, second.Timeline.Failure.ActionHint, "does not establish why the read was empty")
	require.Contains(t, second.Timeline.Failure.ActionHint, "previous destination result is unchanged")
	require.Nil(t, second.Timeline.Failure.Contract)
	require.Equal(t, 1, sinkWrites, "failed expectation must not dispatch the sink")
	currentDestination, err := json.Marshal(destination)
	require.NoError(t, err)
	require.Equal(t, string(previousDestination), string(currentDestination))

	// The empty source snapshot remains a successful read with zero rows, and
	// the failure points to the affected dependent step.
	var ledgerSnapshot, compareSnapshot *pipelinerun.StepSnapshot
	for i := range second.Timeline.Snapshots {
		switch second.Timeline.Snapshots[i].Step {
		case s("ledger"):
			ledgerSnapshot = &second.Timeline.Snapshots[i]
		case s("compare"):
			compareSnapshot = &second.Timeline.Snapshots[i]
		}
	}
	require.NotNil(t, ledgerSnapshot)
	require.NotNil(t, ledgerSnapshot.Output)
	require.NotNil(t, ledgerSnapshot.Output.Details.RowCount)
	require.Equal(t, 0, *ledgerSnapshot.Output.Details.RowCount)
	require.NotNil(t, compareSnapshot)
	require.Nil(t, compareSnapshot.Output)
	ledgerSucceeded := false
	for _, event := range second.Timeline.Events {
		if event.Type == "step_succeeded" && event.Step == s("ledger") && event.Status == "succeeded" {
			ledgerSucceeded = true
		}
		if event.Type == "step_failed" {
			require.Equal(t, s("compare"), event.Step)
		}
	}
	require.True(t, ledgerSucceeded, "lookup read must remain recorded as a successful step")
	// The failed refresh is surfaced through the existing run-failed notification path.
	candidates, err := runNotificationCandidates(s("synthetic"), s("test"), s("test"), s("settlement-join"), second)
	require.NoError(t, err)
	var runFailed bool
	for _, candidate := range candidates {
		if candidate.NotificationType == model.NotificationTypePipelineRunFailed && candidate.SourceRefs["run_slug"] == "run-two" {
			runFailed = true
		}
	}
	require.True(t, runFailed)

	// Third run: a connector failure remains a source-step failure, distinct
	// from the successful empty read above, and still blocks publication.
	mode = lookupFailure
	third, err := run("run-three")
	require.Error(t, err)
	require.Equal(t, s("ledger"), third.Timeline.Failure.Step)
	require.Equal(t, failureSideSource, third.Timeline.Failure.Side)
	require.Equal(t, failureKindDataSource, third.Timeline.Failure.Kind)
	require.Equal(t, pipelinerun.FailureReasonCodeDataSourceConnectionFailed, third.Timeline.Failure.ReasonCode)
	require.NotEqual(t, pipelinerun.FailureReasonCodeTransformInputEmpty, third.Timeline.Failure.ReasonCode)
	require.Equal(t, 1, sinkWrites)
	currentDestination, err = json.Marshal(destination)
	require.NoError(t, err)
	require.Equal(t, string(previousDestination), string(currentDestination))

	// Fourth run: restoring nonempty reference data recovers on rerun.
	mode = lookupRows
	fourth, err := run("run-four")
	require.NoError(t, err)
	require.Equal(t, "succeeded", fourth.Metadata.Status)
	require.Equal(t, 2, sinkWrites)
	require.Len(t, destination, 3)
}

func TestRunnerEmptyLookupWithoutExpectationRemainsValid(t *testing.T) {
	t.Parallel()

	settlements := []map[string]any{
		{"ref": "capture", "gross": int64(10000)},
		{"ref": "refund", "gross": int64(-1500)},
		{"ref": "unknown", "gross": int64(2500)},
	}
	executor := &testutil.FakeQueryExecutor{ExecuteFn: func(
		_ context.Context,
		_ slug.Slug,
		_ slug.Slug,
		query slug.Slug,
		_ map[string]any,
	) (*result.ExecutionResult, error) {
		if query == s("ledger") {
			return result.NewSQLResult("postgres", &result.SQLResult{Rows: []map[string]any{}, ColumnNames: []string{"ref", "gross"}, RowCount: 0}, 1, nil), nil
		}
		return result.NewSQLResult("postgres", &result.SQLResult{Rows: settlements, ColumnNames: []string{"ref", "gross"}, RowCount: len(settlements)}, 1, nil), nil
	}}
	schema := datasourcessvc.Schema[datasourcessvc.SQLSchemaPayload]{
		SchemaTypeValue: datasourcessvc.SchemaTypeSQL, Type: "postgres",
		Payload: datasourcessvc.SQLSchemaPayload{Tables: []datasourcessvc.SchemaTable{{
			Name: "ledger", Columns: []datasourcessvc.SchemaColumn{{Name: "ref", Type: "varchar"}, {Name: "gross", Type: "integer"}},
		}}},
	}
	runner := mustNewRunnerWithStore(executor, &testutil.FakeClock{NowFn: func() time.Time {
		return time.Date(2026, 10, 10, 0, 0, 0, 0, time.UTC)
	}}, NewNoopRunStore(), preValidationMockService{schemas: map[slug.Slug]datasourcessvc.SchemaResult{s("synthetic-ledger"): schema}})
	sinkWrites := 0
	var published []map[string]any
	runner.sinkRuntime = &fakeSinkRuntime{executeFn: func(_ context.Context, input *SinkRuntimeInput) error {
		sinkWrites++
		output, ok := input.SourceResult.Transform()
		require.True(t, ok)
		published = output.Rows
		return nil
	}}
	run, err := runner.Run(t.Context(), RunRequest{OrgSlug: s("synthetic"), ProjectSlug: s("test"), EnvironmentSlug: s("test"), RunSlug: "run-optional-empty", Pipeline: inputExpectationPipeline(false)})
	require.NoError(t, err)
	require.Equal(t, "succeeded", run.Metadata.Status)
	require.Equal(t, 1, sinkWrites)
	require.Len(t, published, 3)
	encoded, err := json.Marshal(published)
	require.NoError(t, err)
	require.JSONEq(t, `[
		{"ref":"capture","expected":null,"difference":null},
		{"ref":"refund","expected":null,"difference":null},
		{"ref":"unknown","expected":null,"difference":null}
	]`, string(encoded))
}

func TestTransformInputExpectationFailureHelpers(t *testing.T) {
	t.Parallel()

	transform := &pipelinespec.TransformSpec{InputExpectations: map[string]pipelinespec.TransformInputExpectation{
		"ledger":      pipelinespec.TransformInputExpectationNonEmpty,
		"settlements": pipelinespec.TransformInputExpectationAny,
	}}
	require.Equal(t, []string{"ledger"}, nonEmptyTransformInputs(transform))
	require.Nil(t, nonEmptyTransformInputs(nil))
	require.Empty(t, nonEmptyTransformInputs(&pipelinespec.TransformSpec{InputExpectations: map[string]pipelinespec.TransformInputExpectation{"settlements": pipelinespec.TransformInputExpectationAny}}))

	name, ok := transformInputExpectationFailureName(&transformsql.InputExpectationError{Input: "ledger"})
	require.True(t, ok)
	require.Equal(t, "ledger", name)

	name, ok = transformInputExpectationFailureName(xerror.Wrapf("isolated transform: %w", transformsql.ErrInputExpectedNonEmpty.WithPublicDetail("ledger")))
	require.True(t, ok)
	require.Equal(t, "ledger", name)

	name, ok = transformInputExpectationFailureName(transformsql.ErrInputExpectedNonEmpty)
	require.True(t, ok)
	require.Empty(t, name)

	_, ok = transformInputExpectationFailureName(xerror.TransformRuntimeProjectionFieldNotFound())
	require.False(t, ok)
}
