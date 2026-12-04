package sql

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/model"
	pipepayload "github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
)

func TestProjectionAliasSpelling(t *testing.T) {
	t.Parallel()
	input := map[string]*pipepayload.Payload{"raw": {
		Representation: model.ContractRepresentationRows,
		Rows:           []map[string]any{{"d": "north"}},
	}}
	for _, tc := range []struct{ projection, name string }{
		{"d AS MatchDate", "matchdate"},
		{"d MatchDate", "matchdate"},
		{"`D`", "d"},
		{"d AS `MatchDate`", "MatchDate"},
		{"d `Match Date`", "Match Date"},
		{"d AS `A``B`", "A`B"},
		{"d AS `A ->[0]`", "A ->[0]"},
		{"d AS 'O''Riley'", "O'Riley"},
		{`d AS "MatchDate"`, "MatchDate"},
		{"d AS /* `Decoy` */ `MatchDate` /* 'Decoy' */", "MatchDate"},
		{"d AS MatchDate # `MatchDate`\n", "matchdate"},
		{"d --\n AS `MatchDate` -- 'Decoy'\n", "MatchDate"},
		{"d /*!50000 AS `MatchDate` */", "MatchDate"},
		{"d /*! AS /* ordinary */ `MatchDate` */", "MatchDate"},
		{"d /*! AS `MatchDate` /* ordinary */ */", "MatchDate"},
		{"d /*! AS `Match/*Date*/` */", "Match/*Date*/"},
		{"d /*T![auto_rand] AS `MatchDate` */", "MatchDate"},
		{"d AS MatchDate /*T![unknown] `Decoy` */", "matchdate"},
	} {
		t.Run(tc.projection, func(t *testing.T) {
			out, err := NewRuntime().Execute(Transform{SQL: "SELECT " + tc.projection + " FROM raw"}, input)
			require.NoError(t, err)
			require.Equal(t, []string{tc.name}, out.ColumnNames)
			require.Equal(t, []map[string]any{{tc.name: "north"}}, out.Rows)
		})
	}
}

func TestLowercaseQuotedAliasMigration(t *testing.T) {
	t.Parallel()
	contract := &pipepayload.Contract{Fields: []pipepayload.ContractField{{
		Name: "matchdate", Type: model.ContractFieldTypeValueString, Required: true,
	}}}
	input := map[string]*pipepayload.Payload{"raw": {
		Representation: model.ContractRepresentationRows,
		Rows:           []map[string]any{{"d": "2024-08-16"}},
	}}
	err := ValidateOutputContractStructure("SELECT d AS `MatchDate` FROM raw", contract)
	require.ErrorIs(t, err, ErrContractMissing)
	for _, alias := range []string{"`matchdate`", "MatchDate"} {
		statement := "SELECT d AS " + alias + " FROM raw"
		require.NoError(t, ValidateOutputContractStructure(statement, contract))
		out, err := NewRuntime().Execute(Transform{SQL: statement, OutputKind: model.TransformOutputKindCSV}, input)
		require.NoError(t, err)
		require.NoError(t, ValidateOutputContract(out, contract))
		require.Equal(t, "matchdate\n2024-08-16\n", out.CSV)
	}
}

func TestProjectionAliasDuplicatesAndReferences(t *testing.T) {
	t.Parallel()
	input := map[string]*pipepayload.Payload{"raw": {
		Representation: model.ContractRepresentationRows,
		Rows:           []map[string]any{{"d": "z", "label": "a"}, {"d": "a", "label": "z"}},
	}}
	for _, tc := range []struct {
		statement string
		want      error
	}{
		{"SELECT d AS `Code`, label AS `Code` FROM raw", ErrContractInvalid},
		{"SELECT d AS CoDe, label AS `code` FROM raw", ErrContractInvalid},
		{"SELECT d AS `Code`, label AS code FROM raw ORDER BY CODE", ErrTypeInput},
		{"SELECT COUNT(*) AS `Code`, COUNT(d) AS code FROM raw HAVING CODE = 2", ErrTypeInput},
	} {
		t.Run(tc.statement, func(t *testing.T) {
			_, err := ValidateTransformSQL(tc.statement)
			require.ErrorIs(t, err, tc.want)
			_, err = NewRuntime().Execute(Transform{SQL: tc.statement}, input)
			require.ErrorIs(t, err, tc.want)
		})
	}

	out, err := NewRuntime().Execute(Transform{SQL: "SELECT d AS `Code`, label AS code FROM raw ORDER BY Code"}, input)
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"Code": "a", "code": "z"}, {"Code": "z", "code": "a"}}, out.Rows)

	statement := "SELECT COUNT(*) AS `Counted`, COUNT(label) AS `CountLabel` FROM raw HAVING counted = 2 AND CountLabel = 2 ORDER BY `Counted`"
	contract, err := InferOutputContractWithInputSchema(statement, model.TransformOutputKindRows, model.DataSourceTypeUnknown,
		map[string]model.ContractFieldType{"raw.label": model.ContractFieldTypeValueString})
	require.NoError(t, err)
	require.Len(t, contract.Fields, 2)
	require.Equal(t, "CountLabel", contract.Fields[0].Name)
	require.Equal(t, "Counted", contract.Fields[1].Name)
	out, err = NewRuntime().Execute(Transform{SQL: statement}, input)
	require.NoError(t, err)
	require.Equal(t, []map[string]any{{"Counted": int64(2), "CountLabel": int64(2)}}, out.Rows)
}

func TestProjectionAliasInCTEAndUnion(t *testing.T) {
	t.Parallel()
	const statement = "WITH named AS (SELECT d AS `MatchDate` FROM raw) " +
		"SELECT MatchDate AS `MatchDate` FROM named UNION ALL SELECT d AS `MatchDate` FROM extra ORDER BY matchdate"
	input := map[string]*pipepayload.Payload{
		"raw":   {Representation: model.ContractRepresentationRows, Rows: []map[string]any{{"d": "2024-08-16"}}},
		"extra": {Representation: model.ContractRepresentationRows, Rows: []map[string]any{{"d": "2024-08-15"}}},
	}
	schema := map[string]model.ContractFieldType{"raw.d": model.ContractFieldTypeValueString, "extra.d": model.ContractFieldTypeValueString}
	contract, err := InferOutputContractWithInputSchema(statement, model.TransformOutputKindCSV, model.DataSourceTypeUnknown, schema)
	require.NoError(t, err)
	require.Len(t, contract.Fields, 1)
	require.Equal(t, "MatchDate", contract.Fields[0].Name)
	out, err := NewRuntime().Execute(Transform{SQL: statement, OutputKind: model.TransformOutputKindCSV}, input)
	require.NoError(t, err)
	require.Equal(t, "MatchDate\n2024-08-15\n2024-08-16\n", out.CSV)

	_, err = ValidateTransformSQL("SELECT d AS `MatchDate` FROM raw UNION ALL SELECT d AS MatchDate FROM extra")
	require.ErrorIs(t, err, ErrContractType)
}
