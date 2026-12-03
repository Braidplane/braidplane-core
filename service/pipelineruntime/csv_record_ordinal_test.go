package pipelineruntime

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/filedata"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/validate"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

func TestCSVRecordOrdinalSelectsFirstLogicalRecord(t *testing.T) {
	t.Parallel()

	content := []byte("sku,label\nA,\"Zebra\nfirst\"\n\nB,Lime\nA,Apple\nB,Amber\n")
	columns, err := filedata.InferCSVFields(content)
	require.NoError(t, err)
	fields := make([]datasourcessvc.SchemaField, 0, len(columns))
	for _, column := range columns {
		fields = append(fields, datasourcessvc.SchemaField{Name: column.Name, Type: column.Type})
	}
	schema := datasourcessvc.Schema[datasourcessvc.FileSchemaPayload]{
		SchemaTypeValue: datasourcessvc.SchemaTypeFile,
		Type:            "s3",
		Payload:         datasourcessvc.FileSchemaPayload{Files: []datasourcessvc.SchemaFile{{Name: "catalog.csv", Fields: fields}}},
	}
	read := func() (*result.ExecutionResult, error) {
		file, err := filedata.ParseCSV(content, filedata.ParseCSVOptions{})
		if err != nil {
			return nil, err
		}
		return result.NewS3Result(file, 0, nil), nil
	}
	runner := mustNewRunnerWithStore(&testutil.FakeQueryExecutor{
		ExecuteFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, map[string]any) (*result.ExecutionResult, error) {
			return read()
		},
		ExecuteInlineFn: func(context.Context, slug.Slug, slug.Slug, map[string]any, map[string]any) (*result.ExecutionResult, error) {
			return read()
		},
	}, &testutil.FakeClock{}, NewNoopRunStore(), preValidationMockService{
		schemas: map[slug.Slug]datasourcessvc.SchemaResult{"catalog": schema},
	})
	pipeline, err := validate.Load("catalog.pipeline.yaml", []byte(`
metadata: {slug: catalog, name: Catalog}
steps:
  - kind: query
    slug: read-catalog
    query:
      data_source_ref: catalog
      operation_type: s3
      operation_inline: {operation: read, key: catalog.csv, format: csv}
      include_csv_record_ordinal: true
  - kind: transform
    slug: deduplicate
    transform:
      inputs: {input: read-catalog}
      input_contract:
        representation: rows
        fields:
          - {name: sku, type: string, required: false}
          - {name: label, type: string, required: false}
          - {name: csv_record_ordinal, type: integer, required: true}
      output_kind: rows
      sql: |
        WITH ranked AS (
          SELECT sku, label, csv_record_ordinal,
                 ROW_NUMBER() OVER (PARTITION BY sku ORDER BY csv_record_ordinal) AS rn
          FROM input
        )
        SELECT sku, label, csv_record_ordinal FROM ranked WHERE rn = 1 ORDER BY sku
`))
	require.NoError(t, err)
	inputContract := pipeline.Steps[1].Transform.InputContract
	require.NoError(t, runner.PreValidateTransforms(t.Context(), "acme", pipeline))
	require.Contains(t, pipeline.Steps[0].Query.OutputContract.Fields, payload.ContractField{
		Name: "csv_record_ordinal", Type: model.ContractFieldTypeValueInteger, Required: true,
	})
	run := func(runSlug string) *pipelinerun.RunResult {
		out, err := runner.Run(t.Context(), RunRequest{OrgSlug: "acme", EnvironmentSlug: "prod", RunSlug: runSlug, Pipeline: pipeline})
		require.NoError(t, err)
		return out
	}

	checkSelection := func(out *pipelinerun.RunResult) {
		t.Helper()
		source := out.StepResults["read-catalog"]
		raw, ok := source.Execution().S3()
		require.True(t, ok)
		require.Equal(t, []string{"sku", "label", "csv_record_ordinal"}, raw.ColumnNames)
		sourcePayload, ok := source.Payload()
		require.True(t, ok)
		require.Contains(t, sourcePayload.Contract.Fields, payload.ContractField{
			Name: "csv_record_ordinal", Type: model.ContractFieldTypeValueInteger, Required: true,
		})
		for i, row := range raw.Rows {
			require.Equal(t, i+1, row["csv_record_ordinal"])
		}
		deduplicated, ok := out.StepResults["deduplicate"].Transform()
		require.True(t, ok)
		require.Equal(t, []map[string]any{
			{"sku": "A", "label": "Zebra\nfirst", "csv_record_ordinal": 1},
			{"sku": "B", "label": "Lime", "csv_record_ordinal": 2},
		}, deduplicated.Rows)
	}
	checkSelection(run("inline"))
	query := pipeline.Steps[0].Query
	query.OperationRef = "catalog-read"
	query.OperationInline = nil
	checkSelection(run("saved"))

	query.OutputContract = nil
	authored, err := json.Marshal(pipeline)
	require.NoError(t, err)
	savedContract := payload.CloneContract(inputContract)
	savedContract.Fields = savedContract.Fields[:2]
	savedOutput, err := json.Marshal(savedContract)
	require.NoError(t, err)
	snapshot, err := json.Marshal(contractplan.OperationContent{
		Data:           json.RawMessage(`{"statement":"{\"type\":\"s3\",\"operation\":\"read\",\"key\":\"catalog.csv\",\"format\":\"csv\"}"}`),
		OutputContract: savedOutput,
	})
	require.NoError(t, err)
	plan, digest, err := contractplan.Compile(contractplan.Input{
		Source:   contractplan.Source{Commit: strings.Repeat("a", 40), Path: "pipelines/catalog.json"},
		Authored: authored,
		Operations: []contractplan.Operation{{
			Step: "read-catalog", Role: "query", Slug: "catalog-read", DataSource: "catalog",
			Revision: "v1", Content: snapshot,
		}},
	})
	require.NoError(t, err)
	runner.executor = capturedTestExecutor{queryExecutor: runner.executor, execute: func(content contractplan.OperationContent) (*result.ExecutionResult, error) {
		require.JSONEq(t, string(savedOutput), string(content.OutputContract))
		return read()
	}}
	compiledRun, err := runner.Run(t.Context(), RunRequest{
		OrgSlug: "acme", EnvironmentSlug: "prod", RunSlug: "saved-compiled",
		CompiledPlan: plan, CompiledPlanDigest: digest,
	})
	require.NoError(t, err)
	checkSelection(compiledRun)

	pipeline.Steps[0].Query.IncludeCSVRecordOrdinal = false
	pipeline.Steps[0].Query.OutputContract = nil
	transform := pipeline.Steps[1].Transform
	transform.InputContract = nil
	transform.SQL = "SELECT csv_record_ordinal FROM input"
	transform.OutputContract = &payload.Contract{Fields: []payload.ContractField{
		{Name: "csv_record_ordinal", Type: model.ContractFieldTypeValueInteger, Required: true},
	}}
	require.ErrorContains(t, runner.PreValidateTransforms(t.Context(), "acme", pipeline), "csv_record_ordinal")
	inputContract.Fields = inputContract.Fields[:2]
	pipeline.Steps[0].Query.OutputContract = payload.CloneContract(inputContract)
	transform.InputContract = inputContract
	transform.OutputContract = nil
	transform.SQL = "SELECT sku, label FROM input"
	out := run("default")
	raw, ok := out.StepResults["read-catalog"].Execution().S3()
	require.True(t, ok)
	require.Equal(t, []string{"sku", "label"}, raw.ColumnNames)
	require.Equal(t, []map[string]any{
		{"sku": "A", "label": "Zebra\nfirst"},
		{"sku": "B", "label": "Lime"},
		{"sku": "A", "label": "Apple"},
		{"sku": "B", "label": "Amber"},
	}, raw.Rows)
}

func TestCSVRecordOrdinalRejectsHeaderCollisions(t *testing.T) {
	t.Parallel()
	for _, column := range []string{"csv_record_ordinal", "CSV_Record_Ordinal"} {
		file, err := filedata.ParseCSV([]byte("sku,"+column+"\nA,source value\n"), filedata.ParseCSVOptions{})
		require.NoError(t, err)
		enriched, err := withCSVRecordOrdinal(result.NewFTPResult(file, 0, nil), 0)
		require.Error(t, err)
		require.Contains(t, xerror.PublicDetail(err), "CSV header conflicts with csv_record_ordinal")
		require.Nil(t, enriched)
		require.Equal(t, "source value", file.Rows[0][column])
	}
}

func TestCSVRecordOrdinalPreservesHeadlessValues(t *testing.T) {
	t.Parallel()
	file, err := filedata.ParseCSV([]byte("100,200\n210,220\n"), filedata.ParseCSVOptions{})
	require.NoError(t, err)
	out, err := withCSVRecordOrdinal(result.NewGitResult(file, 0, nil), 0)
	require.NoError(t, err)
	enriched, ok := out.Git()
	require.True(t, ok)
	require.Equal(t, []string{"col_0", "col_1", "csv_record_ordinal"}, enriched.ColumnNames)
	require.Equal(t, map[string]any{"col_0": "100", "col_1": "200", "csv_row": []any{"100", "200"}, "csv_record_ordinal": 1}, enriched.Rows[0])
	require.NotContains(t, file.Rows[0], "csv_record_ordinal")
}

func TestCSVRecordOrdinalHonorsResponseLimit(t *testing.T) {
	t.Parallel()
	runner := mustNewRunnerWithStore(&testutil.FakeQueryExecutor{}, nil, NewNoopRunStore(), runnerTestDataSourceLookup{})
	require.Equal(t, result.DefaultMaxResponseBytes, runner.maxQueryResponseBytes)

	file, err := filedata.ParseCSV([]byte("id\nfirst\n"), filedata.ParseCSVOptions{})
	require.NoError(t, err)
	source := result.NewFTPResult(file, 0, nil)
	before, err := json.Marshal(source)
	require.NoError(t, err)
	limit := int64(len(before))
	require.NoError(t, source.CheckResponseSize(limit))
	enriched, err := withCSVRecordOrdinal(source, limit)
	require.ErrorIs(t, err, xerror.ExecutionResponseSizeExceeded())
	require.Nil(t, enriched)
}

func TestCSVRecordOrdinalAnnotatesHeaderOnlyResult(t *testing.T) {
	t.Parallel()
	file, err := filedata.ParseCSV([]byte("sku,label\n"), filedata.ParseCSVOptions{})
	require.NoError(t, err)
	enriched, err := withCSVRecordOrdinal(result.NewS3Result(file, 0, nil), result.DefaultMaxResponseBytes)
	require.NoError(t, err)

	step := pipelinespec.Step{Slug: "read-catalog", Query: &pipelinespec.QueryRef{IncludeCSVRecordOrdinal: true}}
	source := pipelinerun.NewStepResult(enriched)
	annotateStepResultPayload(step, step, source, nil)
	p, ok := source.Payload()
	require.True(t, ok)
	require.Equal(t, []payload.ContractField{
		{Name: "sku"},
		{Name: "label"},
		{Name: "csv_record_ordinal", Type: model.ContractFieldTypeValueInteger, Required: true},
	}, p.Contract.Fields)
}
