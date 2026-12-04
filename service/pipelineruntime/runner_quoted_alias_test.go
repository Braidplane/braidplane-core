package pipelineruntime

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

func TestRunnerPreservesQuotedOutputAliasThroughCSVExport(t *testing.T) {
	t.Parallel()
	const expectedCSV = "MatchDate\n2024-08-16\n"
	for _, kind := range []model.TransformOutputKind{model.TransformOutputKindRows, model.TransformOutputKindJSON, model.TransformOutputKindCSV} {
		t.Run(kind.String(), func(t *testing.T) {
			runner := mustNewRunnerWithStore(
				&testutil.FakeQueryExecutor{ExecuteFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, map[string]any) (*result.ExecutionResult, error) {
					return result.NewSQLResult("postgres", &result.SQLResult{
						Rows: []map[string]any{{"d": "2024-08-16"}}, ColumnNames: []string{"d"}, RowCount: 1,
					}, 0, nil), nil
				}},
				&testutil.FakeClock{NowFn: func() time.Time { return time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC) }},
				NewNoopRunStore(),
				preValidationMockService{schemas: map[slug.Slug]datasourcessvc.SchemaResult{
					"postgres-main": datasourcessvc.Schema[datasourcessvc.SQLSchemaPayload]{
						SchemaTypeValue: datasourcessvc.SchemaTypeSQL, Type: "postgres",
						Payload: datasourcessvc.SQLSchemaPayload{Tables: []datasourcessvc.SchemaTable{{
							Name: "matches", Columns: []datasourcessvc.SchemaColumn{{Name: "d", Type: "varchar"}},
						}}},
					},
				}},
			)
			project := &pipelinespec.TransformSpec{
				Inputs: map[string]pipelinespec.StepInput{"raw": {FromStep: "fetch-matches"}},
				SQL:    "SELECT d AS `MatchDate` FROM raw", OutputKind: kind,
			}
			pipeline := &pipelinespec.Pipeline{
				Metadata: pipelinespec.Metadata{Slug: "matches", Name: "Matches"},
				Steps: []pipelinespec.Step{
					{Kind: "query", Slug: "fetch-matches", Query: &pipelinespec.QueryRef{
						DataSourceSlug: "postgres-main", OperationType: "sql", OperationRef: "read-matches",
					}},
					{Kind: "transform", Slug: "project-date", Transform: project},
					{Kind: "transform", Slug: "export-date", Transform: &pipelinespec.TransformSpec{
						Inputs: map[string]pipelinespec.StepInput{"dates": {FromStep: "project-date"}},
						SQL:    "SELECT dates.`MatchDate` AS `MatchDate` FROM dates", OutputKind: model.TransformOutputKindCSV,
						OutputContract: &payload.Contract{Fields: []payload.ContractField{{
							Name: "MatchDate", Type: model.ContractFieldTypeValueString, Required: true,
						}}},
					}},
				},
			}
			require.NoError(t, runner.PreValidateTransforms(t.Context(), "org-a", pipeline))
			require.NotNil(t, project.OutputContract)
			require.Len(t, project.OutputContract.Fields, 1)
			require.Equal(t, "MatchDate", project.OutputContract.Fields[0].Name)

			run, err := runner.Run(t.Context(), RunRequest{
				OrgSlug: "org-a", EnvironmentSlug: "test", RunSlug: "quoted-alias-export", Pipeline: pipeline,
			})
			require.NoError(t, err)
			require.Equal(t, "succeeded", run.Metadata.Status)
			exported, ok := run.StepResults["export-date"].Transform()
			require.True(t, ok)
			require.Equal(t, []string{"MatchDate"}, exported.ColumnNames)
			require.Equal(t, expectedCSV, exported.CSV)

			sink := NewSinkRuntime(&fakeSinkQueryExecutor{executeFn: func(
				_ context.Context, _, _, _ slug.Slug, _ model.EventActor, values map[string]any, _ ...queriessvc.ExecuteOption,
			) (*result.ExecutionResult, error) {
				require.Equal(t, expectedCSV, values[sinkbinding.Input])
				return result.NewFTPResult(&result.FileResult{Operation: "write"}, 0, nil), nil
			}})
			require.NoError(t, sink.Execute(t.Context(), &SinkRuntimeInput{
				OrgSlug: "org-a", SinkBackend: model.SinkBackendFTP, SinkDataSourceSlug: "ftp-main", SinkOperationRef: "write-matches",
				SinkConfig: map[string]any{"path": "exports/matches.csv", "format": "csv"}, SourceResult: run.StepResults["export-date"],
			}))
		})
	}
}
