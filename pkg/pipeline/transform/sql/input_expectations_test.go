package sql

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/model"
	pipepayload "github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func TestSQLRuntimeNonEmptyInputExpectation(t *testing.T) {
	t.Parallel()

	emptyInputs := map[string]map[string]*pipepayload.Payload{
		"empty rows": {"ledger": {Representation: model.ContractRepresentationRows, ColumnNames: []string{"ref", "gross"}, Rows: []map[string]any{}}},
		"empty json": {"ledger": {Representation: model.ContractRepresentationJSON, Document: json.RawMessage(`[]`)}},
		"header only csv": {
			"ledger": {Representation: model.ContractRepresentationCSV, CSV: "ref,gross\n"},
		},
	}
	for name, inputs := range emptyInputs {
		t.Run(name, func(t *testing.T) {
			inputs["settlements"] = &pipepayload.Payload{
				Representation: model.ContractRepresentationRows,
				ColumnNames:    []string{"ref", "gross"},
				Rows: []map[string]any{
					{"ref": "capture", "gross": int64(10000)},
					{"ref": "refund", "gross": int64(-1500)},
					{"ref": "unknown", "gross": int64(2500)},
				},
			}
			transform := Transform{
				SQL: "SELECT s.ref AS ref, l.gross AS expected FROM settlements s LEFT JOIN ledger l ON s.ref = l.ref ORDER BY ref",
				InputContracts: map[string]*pipepayload.Contract{
					"ledger": {Fields: []pipepayload.ContractField{
						{Name: "ref", Type: model.ContractFieldTypeValueString},
						{Name: "gross", Type: model.ContractFieldTypeValueInteger},
					}},
				},
				NonEmptyInputs: []string{"ledger"},
			}

			output, err := NewRuntime().Execute(transform, inputs)
			require.ErrorIs(t, err, ErrInputExpectedNonEmpty)
			var expectation *InputExpectationError
			require.ErrorAs(t, err, &expectation)
			require.Equal(t, "ledger", expectation.Input)
			require.ErrorContains(t, err, `input "ledger" returned zero rows`)
			require.Nil(t, output)

			// Without an explicit expectation the empty dataset remains valid.
			transform.NonEmptyInputs = nil
			output, err = NewRuntime().Execute(transform, inputs)
			require.NoError(t, err)
			require.Equal(t, 3, output.RowCount)
			encoded, err := json.Marshal(output.Rows)
			require.NoError(t, err)
			require.JSONEq(t, `[{"ref":"capture","expected":null},{"ref":"refund","expected":null},{"ref":"unknown","expected":null}]`, string(encoded))
		})
	}
}

func TestSQLRuntimeNonEmptyInputAllowsPartialMatchesAndExplicitOptional(t *testing.T) {
	t.Parallel()

	inputs := map[string]*pipepayload.Payload{
		"settlements": {Representation: model.ContractRepresentationJSON, Document: json.RawMessage(`[{"ref":"capture","gross":10000},{"ref":"refund","gross":-1500},{"ref":"unknown","gross":2500}]`)},
		"ledger":      {Representation: model.ContractRepresentationJSON, Document: json.RawMessage(`[{"ref":"capture","gross":10000},{"ref":"refund","gross":-2000}]`)},
	}
	transform := Transform{
		SQL:            "SELECT s.ref AS ref, l.gross AS expected FROM settlements s LEFT JOIN ledger l ON s.ref = l.ref ORDER BY ref",
		OutputKind:     model.TransformOutputKindRows,
		NonEmptyInputs: []string{"ledger"},
	}
	output, err := NewRuntime(qualificationLimits()).Execute(transform, inputs)
	require.NoError(t, err)
	encoded, err := json.Marshal(output.Rows)
	require.NoError(t, err)
	require.JSONEq(t, `[{"ref":"capture","expected":10000},{"ref":"refund","expected":-2000},{"ref":"unknown","expected":null}]`, string(encoded))

	// An empty lookup is allowed when the input carries no expectation (the "any" default).
	transform.NonEmptyInputs = nil
	inputs["ledger"] = &pipepayload.Payload{Representation: model.ContractRepresentationRows, ColumnNames: []string{"ref", "gross"}}
	output, err = NewRuntime(qualificationLimits()).Execute(transform, inputs)
	require.NoError(t, err)
	require.Equal(t, 3, output.RowCount)
	encoded, err = json.Marshal(output.Rows)
	require.NoError(t, err)
	require.JSONEq(t, `[{"ref":"capture","expected":null},{"ref":"refund","expected":null},{"ref":"unknown","expected":null}]`, string(encoded))
}

func TestSQLRuntimeNonEmptyInputExpectationValidatesInputName(t *testing.T) {
	t.Parallel()

	inputs := runtimeColumn(1)
	_, err := NewRuntime().Execute(Transform{SQL: "SELECT v FROM input", NonEmptyInputs: []string{"missing"}}, inputs)
	require.Error(t, err)
	require.True(t, xerror.Is(err, xerror.InvalidInput(xerror.Pipeline)))
	require.ErrorContains(t, err, `unknown transform input "missing"`)
}

func TestSQLRuntimeNonEmptyInputExpectationChecksEveryDeclaredInput(t *testing.T) {
	t.Parallel()

	inputs := map[string]*pipepayload.Payload{
		"input": {Representation: model.ContractRepresentationJSON, Document: json.RawMessage(`[{"v":1}]`)},
		"empty": {Representation: model.ContractRepresentationJSON, Document: json.RawMessage(`[]`)},
	}
	_, err := NewRuntime().Execute(Transform{
		SQL:            "SELECT i.v AS v, e.v AS e FROM input i LEFT JOIN empty e ON i.v = e.v",
		NonEmptyInputs: []string{"input", "empty"},
	}, inputs)
	require.ErrorIs(t, err, ErrInputExpectedNonEmpty)
	var expectation *InputExpectationError
	require.ErrorAs(t, err, &expectation)
	require.Equal(t, "empty", expectation.Input)
}
