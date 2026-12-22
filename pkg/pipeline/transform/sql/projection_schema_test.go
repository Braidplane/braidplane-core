package sql

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/model"
	pipepayload "github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
)

func TestProjectionSchemaMissingReferences(t *testing.T) {
	schema := map[string]model.ContractFieldType{
		"sales.id":   model.ContractFieldTypeValueInteger,
		"refunds.id": model.ContractFieldTypeValueInteger,
		"items.id":   model.ContractFieldTypeValueInteger,
	}
	for _, tc := range []struct{ name, query, detail string }{
		{"cte", "WITH daily AS (SELECT absent FROM sales) SELECT absent FROM daily", `cte "daily":`},
		{"union alias", "SELECT id FROM sales UNION ALL SELECT r.absent AS id FROM refunds r", `unknown column reference "r.absent"`},
		{"group key", "SELECT COUNT(*) AS n FROM sales GROUP BY absent", `unknown column reference "absent"`},
		{"join relation", "SELECT s.id FROM sales s JOIN missing m ON s.id=m.id", `unknown transform input "missing"`},
		{"join key", "SELECT s.id FROM sales s JOIN refunds r ON s.id=r.absent JOIN items i ON i.id=s.id", `unknown column reference "r.absent"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := InferOutputContractWithInputSchema(tc.query, model.TransformOutputKindRows, model.DataSourceTypePostgres, schema)
			require.Nil(t, out)
			require.ErrorIs(t, err, ErrTypeInput)
			require.ErrorContains(t, err, tc.detail)
			if tc.name == "cte" {
				require.ErrorContains(t, err, `unknown column reference "absent"`)
			}
		})
	}
}

func TestProjectionSchemaUnionConflict(t *testing.T) {
	const union = "SELECT id FROM sales UNION ALL SELECT ref AS id FROM refunds"
	const wrapped = "WITH combined AS (" + union + ") SELECT id FROM combined"
	schema := map[string]model.ContractFieldType{"sales.id": model.ContractFieldTypeValueInteger, "refunds.ref": model.ContractFieldTypeValueString}
	contracts := map[string]*pipepayload.Contract{
		"sales":   {Fields: []pipepayload.ContractField{{Name: "id", Type: schema["sales.id"]}}},
		"refunds": {Fields: []pipepayload.ContractField{{Name: "ref", Type: schema["refunds.ref"]}}},
	}
	target := &pipepayload.Contract{Fields: []pipepayload.ContractField{{Name: "id", Type: model.ContractFieldTypeValueInteger, Required: true}}}
	_, inferErr := InferOutputContractWithInputSchema(wrapped, model.TransformOutputKindRows, model.DataSourceTypePostgres, schema)
	require.ErrorContains(t, inferErr, `cte "combined" projection type inference`)
	for _, err := range []error{inferErr, ValidateTransformInputContracts(wrapped, contracts), ValidateOutputContractTypesWithInputSchema(union, target, model.DataSourceTypePostgres, schema)} {
		require.ErrorIs(t, err, ErrContractType)
		require.ErrorContains(t, err, `input "refunds" field "id" has incompatible type`)
	}
}

func TestProjectionSchemaUnionTimestampAfterNull(t *testing.T) {
	stamp := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	inputs := map[string]*pipepayload.Payload{
		"sales":   {Representation: model.ContractRepresentationRows, Rows: []map[string]any{{"ts": nil}, {"ts": stamp}}},
		"refunds": {Representation: model.ContractRepresentationRows, Rows: []map[string]any{{"ts": stamp}}},
	}
	transform := Transform{SQL: "SELECT ts FROM sales UNION ALL SELECT ts FROM refunds"}
	out, err := NewRuntime().Execute(transform, inputs)
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"ts": nil}, {"ts": stamp}, {"ts": stamp}}, out.Rows)
	inputs["refunds"].Rows[0]["ts"] = stamp.Format(time.RFC3339)
	out, err = NewRuntime().Execute(transform, inputs)
	require.Nil(t, out)
	require.ErrorIs(t, err, ErrContractType)
	require.ErrorContains(t, err, `input "refunds" field "ts" has incompatible runtime type string; expected datetime`)
}

func TestProjectionSchemaUnsupportedSQL(t *testing.T) {
	for _, tc := range []struct{ query, detail string }{
		{"SELECT DISTINCT id FROM a UNION ALL SELECT id FROM b", "SELECT DISTINCT"},
		{"SELECT id FROM a UNION ALL SELECT id FROM b GROUP BY id", "one named row relation"},
		{"SELECT id FROM a UNION ALL SELECT id FROM (SELECT id FROM b) x", "subqueries"},
		{"SELECT id FROM a UNION ALL SELECT * FROM b", "wildcard projections"},
		{"SELECT id FROM a UNION ALL SELECT 1 AS id FROM b", "only column projections"},
		{"SELECT id FROM a WHERE EXISTS (SELECT id FROM b)", "exists subquery"},
		{"SELECT id FROM a WHERE id IN (SELECT id FROM b)", "in subquery"},
		{"SELECT CASE WHEN id + 1 AND id > 2 THEN 1 ELSE 0 END AS flag FROM a", "unsupported CASE predicate operator"},
		{"SELECT SUM(CAST(id+1 AS SIGNED)) AS total FROM a", "supports only column references"},
		{"SELECT 1 AS flag, COUNT(*) AS n FROM a GROUP BY id", "non-aggregate projection"},
		{"SELECT id FROM a JOIN (SELECT id FROM b) x ON a.id=x.id", "subqueries in from are not allowed"},
		{"WITH `bad-name` AS (SELECT id FROM a) SELECT id FROM `bad-name`", `cte name "bad-name"`},
		{"WITH staged AS (WITH nested AS (SELECT id FROM a) SELECT id FROM nested) SELECT id FROM staged", "nested with"},
	} {
		t.Run(tc.query, func(t *testing.T) {
			require.ErrorContains(t, ValidateTransformInputContracts(tc.query, nil), tc.detail)
		})
	}
}

func TestProjectionSchemaNativeFields(t *testing.T) {
	for _, tc := range []struct {
		source model.DataSourceType
		native string
		want   model.ContractFieldType
	}{
		{model.DataSourceTypeBigQuery, " FLOAT64 ", model.ContractFieldTypeValueNumber},
		{model.DataSourceTypeBigQuery, "BOOL", model.ContractFieldTypeValueBoolean},
		{model.DataSourceTypeBigQuery, "RECORD", model.ContractFieldTypeValueObject},
		{model.DataSourceTypeBigQuery, "interval", model.ContractFieldTypeUnknown},
		{model.DataSourceTypeMongoDB, "decimal128", model.ContractFieldTypeValueNumber},
		{model.DataSourceTypeMongoDB, "document", model.ContractFieldTypeValueObject},
		{model.DataSourceTypeMongoDB, "timestamp", model.ContractFieldTypeValueDatetime},
		{model.DataSourceTypeMongoDB, "regex", model.ContractFieldTypeUnknown},
		{model.DataSourceTypeHubSpot, "date", model.ContractFieldTypeValueDatetime},
		{model.DataSourceTypeHTTP, "number", model.ContractFieldTypeValueNumber},
		{model.DataSourceTypeS3, "datetime", model.ContractFieldTypeValueDatetime},
		{model.DataSourceTypeUnknown, "integer", model.ContractFieldTypeUnknown},
		{model.DataSourceTypePostgres, "  ", model.ContractFieldTypeUnknown},
		{model.DataSourceTypePostgres, "numeric(8,2)" + strings.Repeat(" ", 128), model.ContractFieldTypeValueNumber},
	} {
		require.Equal(t, pipepayload.ContractField{Name: "amount", Type: tc.want}, ContractFieldFromNative(tc.source, "amount", tc.native), "%v %q", tc.source, tc.native)
	}
}

func TestProjectionSchemaNormalizationInputs(t *testing.T) {
	inputs := map[string]*pipepayload.Payload{"input": {
		Representation: model.ContractRepresentationRows,
		Rows:           []map[string]any{{"code": nil, "excluded": "x"}, {"code": "x", "excluded": nil}, {"code": "x", "excluded": "x"}},
	}}
	out, err := NewRuntime().Execute(Transform{SQL: "SELECT NULLIF(code, excluded) AS sku FROM input"}, inputs)
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"sku": nil}, {"sku": "x"}, {"sku": nil}}, out.Rows)
	_, err = NewRuntime().Execute(Transform{SQL: "SELECT LOWER(code) AS sku FROM input"}, map[string]*pipepayload.Payload{
		"input": {Representation: model.ContractRepresentationRows, Rows: []map[string]any{{"code": int64(42)}}},
	})
	require.ErrorIs(t, err, ErrRuntimeProjectionExpressionUnsupported)
	require.ErrorContains(t, err, "normalization requires a string input")
}

func TestProjectionSchemaShorthandCommentBoundaries(t *testing.T) {
	require.Equal(t, "SELECT items-> '$[0]' /* items->[1]", normalizeTransformSQLShorthand("SELECT items->[0] /* items->[1]"))
	require.Equal(t, "*/ items-> '$[1]'", normalizeTransformSQLShorthand("*/ items->[1]"))
}
