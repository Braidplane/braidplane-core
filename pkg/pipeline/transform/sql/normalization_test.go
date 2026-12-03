package sql

import (
	"encoding/csv"
	"encoding/json"
	"strings"
	"testing"

	"github.com/Braidplane/braidplane-core/pkg/decimal"
	"github.com/Braidplane/braidplane-core/pkg/model"
	pipepayload "github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	"github.com/stretchr/testify/require"
)

func TestPricingNormalizationAndExport(t *testing.T) {
	statement := `SELECT TRIM(supplier_sku) AS sku, title, product_url,
 CAST(TRIM(list_price) AS DECIMAL(18,2)) AS price,
 STR_TO_DATE(valid_from, '%d.%m.%Y') AS effective_from,
 DATE_FORMAT(STR_TO_DATE(valid_to, '%d.%m.%Y'), '%Y-%m-%d') AS effective_to,
 CASE WHEN NULLIF(TRIM(tag), '') IS NULL THEN 'standard' ELSE LOWER(TRIM(tag)) END AS category
 FROM input ORDER BY sku`
	input := &pipepayload.Payload{Representation: model.ContractRepresentationRows, Rows: []map[string]any{
		{"supplier_sku": " 0002 ", "title": "Żółć, \"duża\"\nlinia", "product_url": "https://example.test/p?id=0002&variant=a%2Bb", "list_price": " 2.675 ", "valid_from": "10.10.2026", "valid_to": "01.11.2026", "tag": " PROMO "},
		{"supplier_sku": "0001", "title": "zero", "product_url": "https://example.test/p?id=0001", "list_price": "0", "valid_from": "29.02.2024", "valid_to": "01.03.2024", "tag": " "},
	}}
	schema := map[string]model.ContractFieldType{}
	for name := range input.Rows[0] {
		schema[name] = model.ContractFieldTypeValueString
	}
	for _, kind := range []model.TransformOutputKind{model.TransformOutputKindRows, model.TransformOutputKindJSON, model.TransformOutputKindCSV} {
		t.Run(kind.String(), func(t *testing.T) {
			_, err := ValidateTransformSQL(statement)
			require.NoError(t, err)
			inferred, err := InferOutputContractWithInputSchema(statement, kind, model.DataSourceTypeHTTP, schema)
			require.NoError(t, err)
			require.NoError(t, ValidateOutputContractTypesWithInputSchemaForOutputKind(statement, kind, inferred, model.DataSourceTypeHTTP, schema))
			output, err := NewRuntime(qualificationLimits()).Execute(Transform{SQL: statement, OutputKind: kind, OutputContract: inferred}, map[string]*pipepayload.Payload{"input": input})
			require.NoError(t, err)
			require.NoError(t, ValidateOutputContract(output, inferred))
			if kind == model.TransformOutputKindCSV {
				want := "sku,title,product_url,price,effective_from,effective_to,category\n0001,zero,https://example.test/p?id=0001,0.00,2024-02-29,2024-03-01,standard\n0002,\"Żółć, \"\"duża\"\"\nlinia\",https://example.test/p?id=0002&variant=a%2Bb,2.68,2026-10-10,2026-11-01,promo\n"
				require.Equal(t, want, output.CSV)
				records, err := csv.NewReader(strings.NewReader(output.CSV)).ReadAll()
				require.NoError(t, err)
				require.Len(t, records, 3)
				require.Equal(t, input.Rows[0]["title"], records[2][1])
				require.Equal(t, input.Rows[0]["product_url"], records[2][2])
				empty, err := NewRuntime().Execute(Transform{SQL: statement, OutputKind: kind}, map[string]*pipepayload.Payload{"input": {Representation: model.ContractRepresentationRows}})
				require.NoError(t, err)
				require.Equal(t, strings.SplitN(want, "\n", 2)[0]+"\n", empty.CSV)
			}
		})
	}
}

func TestNormalizationNullBlankAndLazyBranches(t *testing.T) {
	for _, test := range []struct {
		expr string
		want any
	}{
		{"COALESCE(NULL, NULLIF(TRIM(s), ''), 'fallback')", "fallback"},
		{"COALESCE('', 'fallback')", ""},
		{"COALESCE(0, 1)", int64(0)},
		{"COALESCE('ok', STR_TO_DATE('bad', '%Y-%m-%d'))", "ok"},
		{"CASE WHEN s IS NULL THEN 'null' WHEN TRIM(s) = '' THEN 'blank' ELSE STR_TO_DATE(s, '%Y-%m-%d') END", "blank"},
		{"CASE WHEN NULL = 1 THEN 'yes' ELSE 'unknown' END", "unknown"},
		{"CASE WHEN s IS NULL THEN 'null' END", nil},
		{"UPPER('żółć')", "ŻÓŁĆ"},
		{"LOWER(NULL)", nil},
		{"TRY(CAST(NULL AS SIGNED))", nil},
		{"TRY(STR_TO_DATE(NULL, '%d/%m/%Y'))", nil},
		{"DATE_FORMAT('2024-02-29', '%d.%m.%Y')", "29.02.2024"},
		{"STR_TO_DATE('04/03/2024', '%d/%m/%Y')", "2024-03-04"},
		{"DATE_FORMAT('2024-03-04', '%d/%m/%Y')", "04/03/2024"},
	} {
		t.Run(test.expr, func(t *testing.T) {
			statement := "SELECT " + test.expr + " AS v FROM input"
			contract, err := InferOutputContractWithInputSchema(statement, model.TransformOutputKindRows, model.DataSourceTypeS3, map[string]model.ContractFieldType{"s": model.ContractFieldTypeValueString})
			require.NoError(t, err)
			require.True(t, contract.Fields[0].Nullable)
			output, err := NewRuntime().Execute(Transform{SQL: statement}, map[string]*pipepayload.Payload{"input": {Representation: model.ContractRepresentationRows, Rows: []map[string]any{{"s": " "}}}})
			require.NoError(t, err)
			require.Equal(t, test.want, output.Rows[0]["v"])
			require.NoError(t, ValidateOutputContract(output, contract))
			if test.want == nil {
				contract.Fields[0].Nullable = false
				require.ErrorIs(t, ValidateOutputContract(output, contract), ErrOutputContractViolation)
			}
		})
	}
}

func TestNormalizationRejectsUnsupportedBeforeExecution(t *testing.T) {
	for _, expression := range []string{
		"STR_TO_DATE(s, '%m/%d/%Y')", "STR_TO_DATE(s, s)", "DATE_FORMAT(s, '%Y-%m-%d %H:%i:%s')", "LOWER(s,s)", "COALESCE(s)", "NULLIF(s)", "TRIM(LEADING 'x' FROM s)",
		"COALESCE(SUM(1), 0)", "CASE WHEN s IS NULL THEN COUNT(*) ELSE 0 END", "NULLIF(MAX(s), s)",
		"TRY()", "TRY(s)", "TRY(CAST(s AS CHAR))", "TRY(CAST(s AS DECIMAL(39,2)))", "TRY(CAST(s AS DECIMAL(3,4)))",
		"TRY(STR_TO_DATE(s, s))", "TRY(STR_TO_DATE(s, '%m/%d/%Y'))", "TRY(STR_TO_DATE(s, '%d/%m/%Y'), s)", "TRY(CAST(SUM(s) AS DOUBLE))",
		"CASE s WHEN 'x' THEN 'yes' ELSE 'no' END", "CASE WHEN s LIKE 'x%' THEN 'yes' END", "CASE WHEN s IN ('x') THEN 'yes' END", "ABS(1)",
	} {
		t.Run(expression, func(t *testing.T) {
			statement := "SELECT " + expression + " AS v FROM input"
			_, err := ValidateTransformSQL(statement)
			require.Error(t, err)
			_, err = NewRuntime().Execute(Transform{SQL: statement}, map[string]*pipepayload.Payload{"input": {Representation: model.ContractRepresentationRows, Rows: []map[string]any{{"s": "x"}}}})
			require.Error(t, err)
		})
	}
	for _, expression := range []string{"LOWER(1)", "COALESCE(s,1)", "CASE WHEN s IS NULL THEN 1 ELSE s END"} {
		_, err := InferOutputContractWithInputSchema("SELECT "+expression+" AS v FROM input", model.TransformOutputKindRows, model.DataSourceTypeS3, map[string]model.ContractFieldType{"s": model.ContractFieldTypeValueString})
		require.ErrorIs(t, err, ErrContractType)
	}
}

func TestCalendarDateFailuresAreSafe(t *testing.T) {
	for _, value := range []string{"2026-02-29", "2026-04-31", "2026-1-01", "0000-01-01", "01/02/2026", "2026-10-10T00:00:00Z", "secret.invalid.date"} {
		_, err := NewRuntime().Execute(Transform{SQL: "SELECT STR_TO_DATE(s, '%Y-%m-%d') AS v FROM input"}, map[string]*pipepayload.Payload{"input": {Representation: model.ContractRepresentationRows, Rows: []map[string]any{{"s": value}}}})
		require.ErrorIs(t, err, ErrRuntimeProjectionExpressionUnsupported)
		require.NotContains(t, err.Error(), value)
	}
}

func TestTryConversionTypesAndValues(t *testing.T) {
	for _, test := range []struct {
		name, conversion string
		fieldType        model.ContractFieldType
		valid, overflow  string
		want             string
		strictError      error
	}{
		{"date", "STR_TO_DATE(s, '%d/%m/%Y')", model.ContractFieldTypeValueString, "29/02/2024", "29/02/2025", `"2024-02-29"`, ErrRuntimeProjectionExpressionUnsupported},
		{"signed", "CAST(s AS SIGNED)", model.ContractFieldTypeValueInteger, "9223372036854775807", "9223372036854775808", "9223372036854775807", ErrNumericConversion},
		{"unsigned", "CAST(s AS UNSIGNED)", model.ContractFieldTypeValueInteger, "18446744073709551615", "18446744073709551616", "18446744073709551615", ErrNumericConversion},
		{"double range", "CAST(s AS DOUBLE)", model.ContractFieldTypeValueNumber, "2.5", "1e309", "2.5", ErrNumericConversion},
		{"double precision", "CAST(s AS DOUBLE)", model.ContractFieldTypeValueNumber, "9007199254740992", "9007199254740993", "9007199254740992", ErrNumericConversion},
		{"decimal rounding", "CAST(s AS DECIMAL(3,2))", model.ContractFieldTypeValueDecimal, "2.675", "9.995", "2.68", decimal.ErrConversion},
	} {
		t.Run(test.name, func(t *testing.T) {
			statement := "SELECT TRY(" + test.conversion + ") AS v FROM input"
			kind := model.TransformOutputKindRows
			schema := map[string]model.ContractFieldType{"s": model.ContractFieldTypeValueString}
			contract, err := InferOutputContractWithInputSchema(statement, kind, model.DataSourceTypeS3, schema)
			require.NoError(t, err)
			field := contract.Fields[0]
			require.Equal(t, test.fieldType, field.Type)
			require.True(t, field.Nullable)
			if field.Type == model.ContractFieldTypeValueDecimal {
				require.NotNil(t, field.Precision)
				require.NotNil(t, field.Scale)
				require.Equal(t, 3, *field.Precision)
				require.Equal(t, 2, *field.Scale)
			}
			require.NoError(t, ValidateOutputContractTypesWithInputSchemaForOutputKind(statement, kind, contract, model.DataSourceTypeS3, schema))
			input := &pipepayload.Payload{Representation: model.ContractRepresentationRows, Rows: []map[string]any{
				{"s": test.valid}, {"s": "malformed"}, {"s": test.overflow}, {"s": nil},
			}}
			inputs := map[string]*pipepayload.Payload{"input": input}
			runtime := NewRuntime(qualificationLimits())
			output, err := runtime.Execute(Transform{SQL: statement, OutputKind: kind, OutputContract: contract}, inputs)
			require.NoError(t, err)
			encoded, err := json.Marshal(output.Rows)
			require.NoError(t, err)
			require.Equal(t, `[{"v":`+test.want+`},{"v":null},{"v":null},{"v":null}]`, string(encoded))
			require.NoError(t, ValidateOutputContract(output, contract))
			contract.Fields[0].Nullable = false
			require.ErrorIs(t, ValidateOutputContract(output, contract), ErrOutputContractViolation)

			strict := Transform{SQL: "SELECT " + test.conversion + " AS v FROM input"}
			for _, row := range input.Rows[1:3] {
				_, err := runtime.Execute(strict, map[string]*pipepayload.Payload{"input": {Representation: model.ContractRepresentationRows, Rows: []map[string]any{row}}})
				require.ErrorIs(t, err, test.strictError)
			}
		})
	}
}

func TestTryConversionFiltersCSV(t *testing.T) {
	statement := `SELECT TRY(STR_TO_DATE(match_date, '%d/%m/%Y')) AS match_day,
       TRY(CAST(price AS DECIMAL(18,2))) AS unit_price
FROM input
WHERE TRY(STR_TO_DATE(match_date, '%d/%m/%Y')) IS NOT NULL`
	schema := map[string]model.ContractFieldType{"match_date": model.ContractFieldTypeValueString, "price": model.ContractFieldTypeValueString}
	kind := model.TransformOutputKindJSON
	contract, err := InferOutputContractWithInputSchema(statement, kind, model.DataSourceTypeS3, schema)
	require.NoError(t, err)
	input := map[string]*pipepayload.Payload{"input": {Representation: model.ContractRepresentationCSV, CSV: "match_date,price\n16/08/2024,9007199254740993.25\n31/04/2024,20\n29/02/2024,\n4/03/2024,30\n"}}
	output, err := NewRuntime().Execute(Transform{SQL: statement, OutputKind: kind, OutputContract: contract}, input)
	require.NoError(t, err)
	require.NoError(t, ValidateOutputContract(output, contract))
	decoder := json.NewDecoder(strings.NewReader(string(output.Document)))
	decoder.UseNumber()
	var rows []map[string]any
	require.NoError(t, decoder.Decode(&rows))
	require.Equal(t, []map[string]any{
		{"match_day": "2024-08-16", "unit_price": json.Number("9007199254740993.25")},
		{"match_day": "2024-02-29", "unit_price": nil},
	}, rows)
}

func TestTryConversionKeepsOperandErrorsAndLimits(t *testing.T) {
	for _, test := range []struct {
		expression string
		limits     Limits
		want       error
	}{
		{"TRY(CAST(missing AS SIGNED))", Limits{}, ErrRuntimeProjectionFieldNotFound},
		{"TRY(CAST(CAST(s AS DECIMAL(4,2)) AS SIGNED))", Limits{}, decimal.ErrConversion},
		{"TRY(CAST(1 / 0 AS DOUBLE))", Limits{}, ErrNumericConversion},
		{"TRY(STR_TO_DATE(TRIM(missing), '%d/%m/%Y'))", Limits{}, ErrRuntimeProjectionFieldNotFound},
		{"TRY(STR_TO_DATE(s, '%d/%m/%Y'))", Limits{MaxWork: 1}, ErrWorkBudgetExceeded},
		{"TRY(CAST(s AS DECIMAL(4,2)))", Limits{MaxDepth: 2}, ErrDepthBudgetExceeded},
	} {
		t.Run(test.expression, func(t *testing.T) {
			input := map[string]*pipepayload.Payload{"input": {Representation: model.ContractRepresentationRows, Rows: []map[string]any{{"s": "bad"}}}}
			_, err := NewRuntime(test.limits).Execute(Transform{SQL: "SELECT " + test.expression + " AS v FROM input"}, input)
			require.ErrorIs(t, err, test.want)
		})
	}
}

func TestNormalizationBudgets(t *testing.T) {
	input := map[string]*pipepayload.Payload{"input": {Representation: model.ContractRepresentationRows, Rows: []map[string]any{{"s": "value"}}}}
	for _, expression := range []string{"UPPER(s)", "COALESCE(NULL,NULL,NULL,s)", "CASE WHEN s IS NULL THEN 'a' WHEN s IS NULL THEN 'b' ELSE s END"} {
		_, err := NewRuntime(Limits{MaxWork: 1}).Execute(Transform{SQL: "SELECT " + expression + " AS v FROM input"}, input)
		require.ErrorIs(t, err, ErrWorkBudgetExceeded)
	}
	_, err := NewRuntime(Limits{MaxDepth: 2}).Execute(Transform{SQL: "SELECT LOWER(TRIM(UPPER(s))) AS v FROM input"}, input)
	require.ErrorIs(t, err, ErrDepthBudgetExceeded)
}
