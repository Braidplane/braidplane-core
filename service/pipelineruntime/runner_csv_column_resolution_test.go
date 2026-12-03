package pipelineruntime

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/filedata"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	transformsql "github.com/Braidplane/braidplane-core/pkg/pipeline/transform/sql"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

func TestPreValidateAndExecuteCSVColumnReferences(t *testing.T) {
	t.Parallel()

	const csv = "MatchDate,HomeTeam,Away Team,Code,code,input.Code\n2026-01-02,North,South,A,b,dotted\n"
	inferred, err := filedata.InferCSVFields([]byte(csv))
	require.NoError(t, err)
	var schemaFields []datasourcessvc.SchemaField
	var contractFields []payload.ContractField
	for _, field := range inferred {
		schemaFields = append(schemaFields, datasourcessvc.SchemaField{Name: field.Name, Type: field.Type})
		contractFields = append(contractFields, payload.ContractField{
			Name: field.Name, Type: model.ContractFieldTypeValueString, Required: true,
		})
	}
	runner := &Runner{dataSourceService: preValidationMockService{
		schemas: map[slug.Slug]datasourcessvc.SchemaResult{
			"ftp-main": datasourcessvc.Schema[datasourcessvc.FileSchemaPayload]{
				SchemaTypeValue: datasourcessvc.SchemaTypeFile,
				Type:            "ftp",
				Payload: datasourcessvc.FileSchemaPayload{Files: []datasourcessvc.SchemaFile{{
					Name: "matches.csv", Fields: schemaFields,
				}}},
			},
		},
	}}
	rows, err := filedata.ParseCSV([]byte(csv), filedata.ParseCSVOptions{HasHeader: new(true)})
	require.NoError(t, err)
	inputs := map[string]*payload.Payload{
		"input": {
			Representation: model.ContractRepresentationRows,
			Rows:           rows.Rows, ColumnNames: rows.ColumnNames, RowCount: rows.RowCount,
		},
	}
	runtime := transformsql.NewRuntime()
	outputContract := &payload.Contract{Fields: []payload.ContractField{{
		Name: "result", Type: model.ContractFieldTypeValueString, Required: true,
	}}}

	for _, mode := range []string{"cached schema", "explicit contract"} {
		t.Run(mode, func(t *testing.T) {
			for _, tc := range []struct {
				reference, from, expected string
				preflightError            string
				executionError            string
				withoutOutputContract     bool
			}{
				{reference: "MatchDate", from: "input", expected: "2026-01-02"},
				{reference: "hometeam", from: "input", expected: "North"},
				{reference: "`Away Team`", from: "input", expected: "South"},
				{reference: "input.MATCHDATE", from: "input", expected: "2026-01-02"},
				{reference: "M.`away team`", from: "input AS m", expected: "South"},
				{reference: "Code", from: "input", expected: "A"},
				{reference: "`code`", from: "input", expected: "b"},
				{reference: "m.`Code`", from: "input AS m", expected: "A"},
				{reference: "m.code", from: "input AS m", expected: "b"},
				{reference: "input.Code", from: "input", expected: "A"},
				{reference: "`input.Code`", from: "input", expected: "dotted"},
				{reference: "input.`INPUT.CODE`", from: "input", expected: "dotted"},
				{reference: "CODE", from: "input", preflightError: "ambiguous column reference", executionError: "is ambiguous"},
				{reference: "m.`CODE`", from: "input AS m", preflightError: "ambiguous column reference", executionError: "is ambiguous"},
				{reference: "Code", from: "input", expected: "A", withoutOutputContract: true},
				{reference: "CODE", from: "input", preflightError: "ambiguous column reference", executionError: "is ambiguous", withoutOutputContract: true},
				{reference: "`input.HomeTeam`", from: "input", preflightError: "unknown column reference", executionError: "not found"},
			} {
				name := tc.reference
				if tc.withoutOutputContract {
					name += " without output contract"
				}
				t.Run(name, func(t *testing.T) {
					statement := "SELECT " + tc.reference + " AS result FROM " + tc.from
					query := &pipelinespec.QueryRef{
						DataSourceSlug: "ftp-main", OperationType: "sql", OperationRef: "read-matches",
					}
					if mode == "explicit contract" {
						query.OutputContract = &payload.Contract{Fields: contractFields}
					}
					contract := outputContract
					if tc.withoutOutputContract {
						contract = nil
					}
					pipeline := &pipelinespec.Pipeline{
						Metadata: pipelinespec.Metadata{Slug: "matches", Name: "Matches"},
						Steps: []pipelinespec.Step{
							{Kind: "query", Slug: "read-matches", Query: query},
							{Kind: "transform", Slug: "project-matches", Transform: &pipelinespec.TransformSpec{
								Inputs: map[string]pipelinespec.StepInput{"input": {FromStep: "read-matches"}},
								SQL:    statement, OutputKind: model.TransformOutputKindRows, OutputContract: contract,
							}},
						},
					}
					preflightErr := runner.PreValidateTransforms(context.Background(), "org-a", pipeline)
					output, executionErr := runtime.Execute(transformsql.Transform{
						SQL: statement, OutputKind: model.TransformOutputKindRows, OutputContract: contract,
					}, inputs)
					if tc.preflightError != "" {
						require.ErrorIs(t, preflightErr, transformsql.ErrTypeInput)
						require.ErrorContains(t, preflightErr, tc.preflightError)
						require.ErrorIs(t, executionErr, transformsql.ErrRuntimeProjectionFieldNotFound)
						require.ErrorContains(t, executionErr, tc.executionError)
						return
					}
					require.NoError(t, preflightErr)
					require.NoError(t, executionErr)
					require.Equal(t, []map[string]any{{"result": tc.expected}}, output.Rows)
				})
			}
		})
	}
}
