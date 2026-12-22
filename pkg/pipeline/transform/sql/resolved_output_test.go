package sql

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/model"
	pipepayload "github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
)

func TestResolvedOutputMappingDiagnostics(t *testing.T) {
	const query = "SELECT code AS sku FROM input"
	field := pipepayload.ContractField{Name: "code", Type: model.ContractFieldTypeValueString}
	source := &pipepayload.Contract{Name: "supplier", Fields: []pipepayload.ContractField{field}}
	target := &pipepayload.Contract{Name: "catalog", Fields: []pipepayload.ContractField{{Name: "sku", Type: model.ContractFieldTypeValueString, Required: true}}}
	rows := model.TransformOutputKindRows
	mapping, err := ReadFieldMapping(query)
	require.NoError(t, err)
	require.Equal(t, &FieldMapping{Input: "input", Fields: []MappingField{{Name: "sku", Expression: "`code`"}}}, mapping)
	require.NoError(t, ValidateFieldMappingContracts(query, rows, source, target))
	for _, tc := range []struct {
		query  string
		source *pipepayload.Contract
		kind   model.TransformOutputKind
		detail string
	}{
		{query, &pipepayload.Contract{Fields: source.Fields}, rows, "named contract"},
		{query, &pipepayload.Contract{Name: "supplier", Fields: []pipepayload.ContractField{field, field}}, rows, "field names must be unique"},
		{query + " # keep", source, rows, "comments"},
		{query + " -- keep", source, rows, "comments"},
		{query, source, model.TransformOutputKind(-1), "select rows, json or csv"},
	} {
		err := ValidateFieldMappingContracts(tc.query, tc.kind, tc.source, target)
		require.ErrorIs(t, err, ErrFieldMappingUnsupported)
		require.ErrorContains(t, err, tc.detail)
	}
	sql, err := WriteFieldMapping(FieldMapping{Input: "input", Fields: []MappingField{{Name: "sku", Expression: "code AS extra, code"}}})
	require.Empty(t, sql)
	require.ErrorContains(t, err, "exactly one field")
	require.ErrorContains(t, ValidateFieldMappingContracts("SELECT missing AS sku FROM input", rows, source, target), `unknown column reference "missing"`)
	target.Fields[0].Type = model.ContractFieldTypeValueInteger
	require.ErrorContains(t, ValidateFieldMappingContracts(query, rows, source, target), `field "sku" expects integer but projection resolves to string`)
}

func TestResolvedOutputDeclarations(t *testing.T) {
	const query = "SELECT amount FROM input"
	rows := model.TransformOutputKindRows
	source := model.DataSourceTypePostgres
	field := pipepayload.ContractField{Name: "amount", Type: model.ContractFieldTypeValueDecimal}
	require.ErrorContains(t, ValidateOutputContractStructure(query, &pipepayload.Contract{Fields: []pipepayload.ContractField{field}}), "decimal fields require precision and scale")
	field.Type = model.ContractFieldTypeValueInteger
	require.ErrorContains(t, ValidateOutputContractStructure(query, &pipepayload.Contract{Fields: []pipepayload.ContractField{field, field}}), `duplicate output contract field "amount"`)
	require.NoError(t, ValidateOutputContractTypesWithInputSchema(query, nil, model.DataSourceTypeUnknown, nil))
	_, err := InferOutputContractWithInputSchema(query, rows, model.DataSourceTypeUnknown, nil)
	require.ErrorIs(t, err, ErrTypeInput)
	schema := map[string]model.ContractFieldType{"amount": model.ContractFieldTypeValueDecimal}
	_, err = InferOutputContractWithInputSchema(query, rows, source, schema)
	require.ErrorContains(t, err, `decimal output field "amount" requires an explicit output contract`)
	inferred, err := InferOutputContractWithInputSchema("SELECT CAST(amount AS DECIMAL(12,2)) AS total FROM input", rows, source, schema)
	require.NoError(t, err)
	require.Len(t, inferred.Fields, 1)
	total := inferred.Fields[0]
	require.Equal(t, "total", total.Name)
	require.Equal(t, model.ContractFieldTypeValueDecimal, total.Type)
	require.Equal(t, new(12), total.Precision)
	require.Equal(t, new(2), total.Scale)
}

func TestResolvedOutputNestedRowFields(t *testing.T) {
	const query = "SELECT JSON_OBJECT('sku', code) AS product FROM input"
	schema := map[string]model.ContractFieldType{"code": model.ContractFieldTypeValueString}
	for _, path := range []string{"product.sku", "product.absent"} {
		target := &pipepayload.Contract{Fields: []pipepayload.ContractField{{Name: path, Type: model.ContractFieldTypeValueString}}}
		validate := func() error {
			return ValidateOutputContractTypesWithInputSchemaForOutputKind(query, model.TransformOutputKindRows, target, model.DataSourceTypePostgres, schema)
		}
		require.NoError(t, validate())
		target.Fields[0].Required = true
		err := validate()
		require.ErrorIs(t, err, ErrContractType)
		require.ErrorContains(t, err, path)
		require.ErrorContains(t, err, `projection "product" is serialized as a string`)
	}
}

func TestResolvedOutputWireValidation(t *testing.T) {
	target := &pipepayload.Contract{Fields: []pipepayload.ContractField{{Name: "sku", Type: model.ContractFieldTypeValueString}}}
	doc := &pipepayload.Output{OutputKind: model.TransformOutputKindJSON}
	require.NoError(t, ValidateOutputContract(doc, target))
	target.Fields[0].Required = true
	csv := &pipepayload.Output{OutputKind: model.TransformOutputKindCSV, ColumnNames: []string{"sku"}}
	require.NoError(t, ValidateOutputContract(csv, target))
	for _, tc := range []struct {
		output *pipepayload.Output
		detail string
	}{
		{doc, `document is empty: required field "sku" is missing`},
		{&pipepayload.Output{OutputKind: model.TransformOutputKindJSON, Document: []byte(`{"sku":`)}, "document:"},
		{&pipepayload.Output{OutputKind: model.TransformOutputKindCSV, ColumnNames: csv.ColumnNames, CSV: "sku\n\"unfinished"}, "csv:"},
		{&pipepayload.Output{OutputKind: model.TransformOutputKindUnknown}, "unsupported output kind"},
	} {
		err := ValidateOutputContract(tc.output, target)
		require.ErrorIs(t, err, ErrOutputContractViolation)
		require.ErrorContains(t, err, tc.detail)
	}
}
