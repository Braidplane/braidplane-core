package checkpoints

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/postgresreceipt"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

func TestReceiptCheckpointRoundTrip(t *testing.T) {
	raw := []byte(`metadata: {slug: daily, name: Daily}
steps:
  - kind: query
    slug: read
    query:
      data_source_ref: db
      operation_type: sql
      operation_inline: {sql: SELECT 1}
      output_contract: &rows
        name: amounts
        representation: rows
        fields:
          - {name: currency, type: string, required: true}
          - {name: amount, type: decimal, precision: 38, scale: 2, required: true}
  - kind: sink
    slug: totals
    sink:
      input: read
      data_source_ref: db
      operation_type: sql
      operation_inline: {schema: reports, table: totals}
      input_contract: *rows
      postgres_receipt: grouped_sum_v1
      idempotency_class: deduplicated_by_ledger
`)
	p, err := spec.Load("daily.yaml", raw)
	require.NoError(t, err)
	authored, err := json.Marshal(p)
	require.NoError(t, err)
	compiled, id, err := contractplan.Compile(contractplan.Input{Authored: authored, Source: contractplan.Source{Commit: strings.Repeat("a", 40), Path: "daily.yaml"}})
	require.NoError(t, err)
	frozen, err := contractplan.Read(compiled, id)
	require.NoError(t, err)
	require.Equal(t, `INSERT INTO "reports"."totals" ("currency", "amount") SELECT "currency", pg_catalog.sum("amount") FROM pg_catalog.jsonb_to_recordset($1::jsonb) AS src("currency" text, "amount" numeric) GROUP BY "currency"`, frozen.ReceiptOperations["totals"])
	plan := deploymentplan.Plan{Organization: "acme", Project: "sales", Environment: "dev", TemplateDigest: id, CompiledDigest: id, CompiledPlan: compiled, Pipeline: p}
	for _, step := range p.Steps {
		plan.Targets = append(plan.Targets, deploymentplan.Target{Step: step.Slug, Role: step.Kind, Reference: "db", DataSource: "db", BindingRevision: "rev", ConfigDigest: "sha256:" + strings.Repeat("b", 64)})
	}
	encoded, digest, err := deploymentplan.Encode(plan)
	require.NoError(t, err)
	input := &result.SQLResult{ColumnNames: []string{"currency", "amount"}, Rows: []map[string]any{{"currency": "EUR", "amount": json.Number("9007199254740993.01")}}, RowCount: 1}
	c := run.ReplayCheckpoint{OrgSlug: "acme", ProjectSlug: "sales", EnvironmentSlug: "dev", RunSlug: "root", Pipeline: p, CompiledPlan: compiled, CompiledPlanDigest: id, DeploymentPlan: encoded, DeploymentResolutionDigest: digest, Results: map[slug.Slug]*run.StepResult{"read": run.NewStepResult(result.NewSQLResult("postgres", input, 0, nil))}}
	origin := postgresreceipt.Origin{Installation: "one", Organization: 1, Project: 2, Environment: 3, Pipeline: 4, Version: 5, Root: "root"}
	dest := map[slug.Slug]postgresreceipt.Destination{"totals": {Provider: "postgres", Database: "db-id", Relation: "table-id", Generation: "first"}}
	require.Error(t, c.CheckPostgresReceipts(origin, dest))
	missing := c
	missing.Results = nil
	require.Error(t, missing.PinPostgresReceipts(origin, dest))
	require.Nil(t, missing.PostgresReceipts)
	oversized := c
	large := *input
	large.Rows = []map[string]any{{"currency": strings.Repeat("x", run.MaxCheckpointBytes), "amount": json.Number("1.00")}}
	oversized.Results = map[slug.Slug]*run.StepResult{"read": run.NewStepResult(result.NewSQLResult("postgres", &large, 0, nil))}
	require.Error(t, oversized.PinPostgresReceipts(origin, dest))
	require.Nil(t, oversized.PostgresReceipts)
	require.NoError(t, c.PinPostgresReceipts(origin, dest))
	require.Error(t, c.PinPostgresReceipts(origin, dest))
	envelope, err := marshalCheckpointPipeline(p, c.PostgresReceipts)
	require.NoError(t, err)
	require.NotContains(t, string(envelope), "9007199254740993")
	var altered checkpointPipelineEnvelope
	require.NoError(t, json.Unmarshal(envelope, &altered))
	altered.Receipts = nil
	stripped, err := json.Marshal(altered)
	require.NoError(t, err)
	_, _, err = unmarshalCheckpointPipeline(stripped)
	require.Error(t, err)
	results, err := json.Marshal(c.Results)
	require.NoError(t, err)
	c.Results = nil
	require.NoError(t, json.Unmarshal(results, &c.Results))
	c.PostgresReceipts = nil
	c.Pipeline, c.PostgresReceipts, err = unmarshalCheckpointPipeline(envelope)
	require.NoError(t, err)
	c.RunSlug = "recovery-of-recovery"
	require.NoError(t, c.CheckPostgresReceipts(origin, dest))
	drift := dest["totals"]
	drift.Generation = "restored"
	require.Error(t, c.CheckPostgresReceipts(origin, map[slug.Slug]postgresreceipt.Destination{"totals": drift}))
	stored, _ := c.Results["read"].Payload()
	stored.Rows[0]["amount"] = json.Number("9007199254740993.02")
	require.Error(t, c.CheckPostgresReceipts(origin, dest))
	p.Steps[1].Sink.PostgresReceipt = nil
	_, _, err = deploymentplan.Encode(plan)
	require.Error(t, err)
}

func TestOldCheckpointsHaveNoReceipts(t *testing.T) {
	p := &spec.Pipeline{Metadata: spec.Metadata{Slug: "legacy", Name: "Legacy"}}
	legacy, err := json.Marshal(p)
	require.NoError(t, err)
	v1, err := marshalCheckpointPipeline(p, nil)
	require.NoError(t, err)
	for _, raw := range [][]byte{legacy, v1} {
		loaded, pins, err := unmarshalCheckpointPipeline(raw)
		require.NoError(t, err)
		require.Equal(t, p, loaded)
		require.Nil(t, pins)
	}
}
