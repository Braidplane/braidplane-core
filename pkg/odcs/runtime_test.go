package odcs_test

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/model"
	"github.com/Braidplane/braidplane-core/pkg/odcs"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	transformsql "github.com/Braidplane/braidplane-core/pkg/pipeline/transform/sql"
	"github.com/stretchr/testify/require"
)

func TestConvertedFlatFixtureAtQueryOutput(t *testing.T) {
	document, err := os.ReadFile("testdata/supported.json")
	require.NoError(t, err)
	converted, err := odcs.Convert(document, "order")
	require.NoError(t, err)
	require.Empty(t, converted.Diagnostics)
	require.NotNil(t, converted.Shape)
	converted.Shape.Representation = model.ContractRepresentationRows

	for _, tc := range []struct {
		name, field string
		value       any
		rule        string
	}{
		{name: "valid batch"},
		{name: "optional null", field: "email"},
		{name: "optional type without rules", field: "metadata", value: "opaque", rule: "type"},
		{name: "exact integer enum", field: "id", value: json.Number("9007199254740995"), rule: "enum"},
		{name: "string enum", field: "state", value: "unknown", rule: "enum"},
		{name: "lower bound", field: "total", value: json.Number("-1"), rule: "min"},
		{name: "upper bound", field: "total", value: json.Number("101"), rule: "max"},
		{name: "email format", field: "email", value: "wrong", rule: "format"},
		{name: "UUID format", field: "external_id", value: "wrong", rule: "format"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := map[string]any{
				"id": json.Number("9007199254740993"), "enabled": true, "state": "new",
				"total": json.Number("100"), "email": "orders@example.test",
				"external_id": "f8655bc4-f3c6-4551-adeb-c9f2fb80d45d",
				"metadata":    map[string]any{}, "labels": []any{},
			}
			if tc.field != "" {
				row[tc.field] = tc.value
			}
			output := result.NewSQLResult("postgres", &result.SQLResult{
				Rows: []map[string]any{row}, RowCount: 1,
				ColumnNames: []string{"id", "enabled", "state", "total", "email", "external_id", "metadata", "labels"},
			}, 0, nil)
			err := pipelinerun.ValidateQueryOutputContractAtRuntime(output, converted.Shape)
			if tc.rule == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, pipelinerun.ErrQueryOutputContractSchemaMismatch)
			var failure *payload.ContractFieldValidationError
			require.ErrorAs(t, err, &failure)
			require.Equal(t, tc.field, failure.FieldName)
			require.Equal(t, tc.rule, failure.Rule.String())
		})
	}
}

func TestFlatTypeAtRuntimeBoundaries(t *testing.T) {
	document, err := os.ReadFile("testdata/supported.json")
	require.NoError(t, err)
	converted, err := odcs.Convert(document, "summary")
	require.NoError(t, err)
	require.NotNil(t, converted.Shape)
	require.Condition(t, func() bool {
		for _, entry := range converted.Coverage {
			if entry.Path == "$.schema[0].properties[0].logicalType" {
				return entry.State == "enforced"
			}
		}
		return false
	})
	inline := &payload.Contract{Fields: []payload.ContractField{{Name: "count", Type: model.ContractFieldTypeValueInteger, Nullable: true}}}
	for origin, shape := range map[string]*payload.Contract{"inline": inline, "odcs": converted.Shape} {
		contract := *shape
		contract.Representation = model.ContractRepresentationRows
		contract.RootShape = model.ContractRootShapeUnknown
		for _, tc := range []struct {
			name  string
			row   map[string]any
			valid bool
		}{
			{"missing", map[string]any{}, true},
			{"null", map[string]any{"count": nil}, true},
			{"integer", map[string]any{"count": json.Number("9007199254740993")}, true},
			{"fraction", map[string]any{"count": json.Number("1.25")}, false},
			{"invalid", map[string]any{"count": "private-value"}, false},
		} {
			t.Run(origin+"/"+tc.name, func(t *testing.T) {
				rows := []map[string]any{{"count": 1}, tc.row}
				execution := result.NewSQLResult("postgres", &result.SQLResult{Rows: rows, RowCount: 2, ColumnNames: []string{"count"}}, 0, nil)
				input := &payload.Payload{Representation: contract.Representation, Rows: rows}
				output := &payload.Output{OutputKind: model.TransformOutputKindRows, Rows: rows}
				for port, err := range map[string]error{
					"query":            pipelinerun.ValidateQueryOutputContractAtRuntime(execution, &contract),
					"transform input":  transformsql.NewRuntime().ValidateInputContext(t.Context(), input, &contract),
					"transform output": transformsql.ValidateOutputContract(output, &contract),
					"sink":             pipelinerun.ValidateSinkInputContract(pipelinerun.NewStepResult(execution), &contract),
				} {
					if tc.valid {
						require.NoError(t, err, port)
						continue
					}
					var failure *payload.ContractFieldValidationError
					require.ErrorAs(t, err, &failure, port)
					require.Equal(t, "count", failure.FieldName)
					require.Equal(t, "type", failure.Rule.String())
					require.NotContains(t, err.Error(), "private-value")
				}
			})
		}
	}
}

func TestSerializedFlatTypes(t *testing.T) {
	precision, scale := 18, 2
	contract := &payload.Contract{Representation: model.ContractRepresentationRows, Fields: []payload.ContractField{
		{Name: "count", Type: model.ContractFieldTypeValueInteger, Nullable: true},
		{Name: "price", Type: model.ContractFieldTypeValueDecimal, Precision: &precision, Scale: &scale},
	}}
	for _, tc := range []struct {
		name, media, body string
		valid             bool
	}{
		{"serialized CSV", "text/csv", "count,price\n2,9007199254740993.01\n", true},
		{"fractional CSV", "text/csv", "count,price\n2.5,1.00\n", false},
		{"exact JSON", "application/json", `[{"count":2,"price":9007199254740993.01}]`, true},
		{"quoted JSON integer", "application/json", `[{"count":"2"}]`, false},
		{"rounding", "application/json", `[{"price":"1.001"}]`, false},
		{"unsupported", "application/octet-stream", "private-data", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			execution := result.NewHTTPResult(&result.HTTPResult{Headers: map[string]string{"Content-Type": tc.media}, Body: []byte(tc.body)}, 0, nil)
			queryErr := pipelinerun.ValidateQueryOutputContractAtRuntime(execution, contract)
			sinkErr := pipelinerun.ValidateSinkInputContract(pipelinerun.NewStepResult(execution), contract)
			if tc.valid {
				require.NoError(t, queryErr)
				require.NoError(t, sinkErr)
			} else {
				require.ErrorIs(t, queryErr, pipelinerun.ErrQueryOutputContractSchemaMismatch)
				require.ErrorIs(t, sinkErr, pipelinerun.ErrSinkInputContractViolation)
			}
		})
	}
}
