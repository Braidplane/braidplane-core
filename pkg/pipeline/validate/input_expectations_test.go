package validate

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/model"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
)

const inputExpectationsPipeline = `metadata:
  slug: settlement-compare
  name: Settlement compare
steps:
  - kind: query
    slug: fetch-settlements
    query:
      data_source_ref: warehouse
      operation_type: sql
      operation_ref: fetch-settlements
      output_contract:
        fields:
          - name: ref
            type: string
            required: true
          - name: gross
            type: integer
            required: true
  - kind: query
    slug: fetch-ledger
    query:
      data_source_ref: warehouse
      operation_type: sql
      operation_ref: fetch-ledger
      output_contract:
        fields:
          - name: ref
            type: string
            required: true
          - name: gross
            type: integer
            required: true
  - kind: transform
    slug: compare-lines
    transform:
      inputs:
        settlements: fetch-settlements
        ledger: fetch-ledger
      input_expectations:
        ledger: nonempty
        settlements: any
      sql: SELECT s.ref AS ref, l.gross AS expected FROM settlements s LEFT JOIN ledger l ON s.ref = l.ref
      output_kind: rows
      output_contract:
        fields:
          - name: ref
            type: string
            required: true
          - name: expected
            type: integer
            nullable: true
`

func TestValidateTransformInputExpectations(t *testing.T) {
	t.Parallel()

	pipeline, err := Load("input-expectations.pipeline.yaml", []byte(inputExpectationsPipeline))
	require.NoError(t, err)
	transform := pipeline.Steps[2].Transform
	require.Equal(t, pipelinespec.TransformInputExpectationNonEmpty, transform.InputExpectations["ledger"])
	require.Equal(t, pipelinespec.TransformInputExpectationAny, transform.InputExpectations["settlements"])

	for _, tc := range []struct {
		name         string
		expectations map[string]pipelinespec.TransformInputExpectation
		wantErr      string
	}{
		{name: "nil", expectations: nil},
		{name: "empty map", expectations: map[string]pipelinespec.TransformInputExpectation{}, wantErr: "at least one entry"},
		{name: "unknown input", expectations: map[string]pipelinespec.TransformInputExpectation{"missing": pipelinespec.TransformInputExpectationNonEmpty}, wantErr: "names an unknown transform input"},
		{name: "unknown expectation", expectations: map[string]pipelinespec.TransformInputExpectation{"ledger": "required"}, wantErr: "must be any or nonempty"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			transformSpec := &pipelinespec.TransformSpec{
				Inputs:            map[string]pipelinespec.StepInput{"settlements": {FromStep: "fetch-settlements"}, "ledger": {FromStep: "fetch-ledger"}},
				InputExpectations: tc.expectations,
				SQL:               "SELECT 1 AS value FROM settlements",
				OutputKind:        model.TransformOutputKindRows,
			}
			err := validateTransformInputExpectations(transformSpec)
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}
