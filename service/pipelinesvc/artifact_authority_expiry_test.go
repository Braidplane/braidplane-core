package pipelinesvc

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/postgres/deploymentresolutions"
)

func ordersArtifactOperation(t *testing.T, verb string) contractplan.OperationContent {
	t.Helper()
	return contractplan.OperationContent{Data: mustJSON(t, map[string]string{"statement": `{"operation":"` + verb + `","format":"csv","path":"orders.csv"}`})}
}

func TestArtifactAdmissionStopsAtRevokedAuthority(t *testing.T) {
	t.Parallel()
	source := pipelinerun.RunSourceSummary{RootRunSlug: "root", Type: model.PipelineRunSourceTypeManual, Entrypoint: model.PipelineRunSourceEntrypointUI}
	spec := testPipelineSpec()
	spec.Steps = append(spec.Steps, pipelinespec.Step{Slug: "export", Kind: "sink", Sink: &pipelinespec.SinkSpec{ArtifactDelivery: true}})
	for _, tc := range []struct {
		name  string
		reads int
		want  error
	}{
		{"retry", 0, errArtifactBinding},
		{"lock", 1, context.Canceled},
		{"protected", 1, errArtifactBinding},
		{"disabled", 2, errArtifactHandoffDisabled},
		{"lookup", 3, context.Canceled},
		{"corrupt", 3, nil},
		{"revoked", 3, errArtifactBinding},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reads := 0
			db := &pipelineStorageFixtureDB{query: func(sql string, args []any) pgx.Row {
				reads++
				return pipelineStorageFixtureRow(func(dst []any) error {
					switch reads {
					case 1:
						require.Contains(t, sql, "LockPipelineTriggerTopology")
						if tc.name == "lock" {
							return context.Canceled
						}
						*dst[0].(*bool) = tc.name == "protected"
					case 2:
						require.Contains(t, sql, "PipelineArtifactHandoffsActive")
						*dst[0].(*bool) = tc.name != "disabled"
					case 3:
						require.Contains(t, sql, "ArtifactProducerCompletionAuthority")
						require.Equal(t, []any{spec.Metadata.Slug.String(), "reviewed", "export"}, args[3:])
						if tc.name == "lookup" {
							return context.Canceled
						}
						if tc.name == "corrupt" {
							*dst[0].(*[]byte) = []byte("{")
						} else {
							*dst[0].(*[]byte) = mustJSON(t, map[string]any{"writer_content": ordersArtifactOperation(t, "write"), "reader_content": ordersArtifactOperation(t, "read"), "authority": model.CompletionAuthoritySnapshot{PrincipalID: "former-editor", Valid: false}})
						}
					default:
						t.Fatal("unexpected admission lookup")
					}
					return nil
				})
			}}
			svc := service{txm: fakePipelineStoreTxManager{tx: db}, artifact: &ftpArtifactRuntime{}}
			attempt := source
			if tc.name == "retry" {
				attempt.AttemptNumber = 2
			}
			err := svc.admitArtifactProducer(t.Context(), "org", "project", "dev", spec, attempt, ptrString("reviewed"))
			require.Equal(t, tc.reads, reads)
			if tc.want != nil {
				require.ErrorIs(t, err, tc.want)
			} else {
				require.ErrorContains(t, err, "unexpected end of JSON input")
			}
		})
	}
}

func TestArtifactReceiptRequiresCurrentBindingAndRetainedProducer(t *testing.T) {
	t.Parallel()
	spec := testPipelineSpec()
	step := spec.Steps[0]
	revision := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	op := contractplan.Operation{
		Role:           "query",
		Step:           step.Slug,
		Slug:           step.Query.OperationRef,
		DataSource:     step.Query.DataSourceSlug,
		DataSourceType: model.DataSourceTypeFTP,
		Revision:       revision.Format(time.RFC3339Nano),
		Content:        mustJSON(t, ordersArtifactOperation(t, "read")),
	}
	raw, digest, err := contractplan.Compile(contractplan.Input{Source: contractplan.Source{Commit: strings.Repeat("a", 40), Path: "pipelines/orders.json"}, Authored: mustJSON(t, spec), Operations: []contractplan.Operation{op}})
	require.NoError(t, err)
	for _, tc := range []struct {
		name  string
		reads int
		want  error
	}{
		{"missing handoff", 0, errArtifactBinding},
		{"unbound", 0, errArtifactBinding},
		{"unconfirmed", 1, errArtifactBinding},
		{"format", 1, errArtifactBinding},
		{"removed", 2, errArtifactBinding},
		{"database", 2, context.Canceled},
		{"rebound", 2, errArtifactBinding},
		{"no lineage", 2, errArtifactBinding},
		{"missing producer", 3, errArtifactBinding},
		{"producer lookup", 3, context.Canceled},
		{"corrupt plan", 3, errArtifactBinding},
	} {
		t.Run(tc.name, func(t *testing.T) {
			snapshot := &model.PipelineCompletionSnapshot{
				ArtifactDeliveryID:    uuid.New(),
				ArtifactEnvironmentID: 4,
				FinalAttemptRunSlug:   "attempt",
				AncestorPipelines:     []string{"earlier", "producer"},
				ArtifactHandoff: &model.PipelineArtifactHandoff{
					DownstreamQueryStepSlug: step.Slug,
					UpstreamSinkStepSlug:    "export",
				},
			}
			target := deploymentplan.Target{Role: "query", Step: step.Slug, DataSource: "files", Reference: op.DataSource, ConfigDigest: "config", BindingRevision: op.Revision}
			switch tc.name {
			case "missing handoff":
				snapshot.ArtifactHandoff = nil
			case "unbound":
				target.BindingRevision = ""
			case "no lineage":
				snapshot.AncestorPipelines = nil
			}
			plan := &deploymentplan.Plan{Organization: "org", Project: "project", Environment: "dev", Pipeline: spec, CompiledPlan: raw, CompiledDigest: digest, Targets: []deploymentplan.Target{target}}
			reads := 0
			db := &pipelineStorageFixtureDB{query: func(sql string, args []any) pgx.Row {
				reads++
				return pipelineStorageFixtureRow(func(dst []any) error {
					switch reads {
					case 1:
						require.Contains(t, sql, "FindArtifactDelivery")
						*dst[3].(*int64) = 4
						*dst[4].(*string) = "attempt"
						*dst[5].(*string) = "export"
						*dst[9].(*string) = "retained"
						*dst[12].(*int64) = 7
						*dst[13].(*string) = "config"
						*dst[24].(*pgtype.Timestamptz) = pgtype.Timestamptz{Valid: tc.name != "unconfirmed", Time: revision}
						*dst[25].(*string) = model.DataSourceTypeFTP.String()
						*dst[26].(*string) = "csv"
						if tc.name == "format" {
							*dst[26].(*string) = "json"
						}
					case 2:
						require.Contains(t, sql, "LockFTPArtifactQualificationBinding")
						if tc.name == "removed" {
							return pgx.ErrNoRows
						}
						if tc.name == "database" {
							return context.Canceled
						}
						*dst[0].(*int) = 4
						*dst[1].(*int) = 7
						*dst[2].(*pgtype.Timestamptz) = pgtype.Timestamptz{Valid: true, Time: revision}
						*dst[3].(*slug.Slug) = "files"
						if tc.name == "rebound" {
							*dst[1].(*int) = 8
						}
					case 3:
						require.Contains(t, sql, "FindPipelineDeploymentResolution")
						require.Equal(t, []any{"producer", "retained"}, args[3:])
						if tc.name == "missing producer" {
							return pgx.ErrNoRows
						}
						if tc.name == "producer lookup" {
							return context.Canceled
						}
						*dst[1].(*[]byte) = []byte("corrupt")
					default:
						t.Fatal("read operation lookup must not follow failed provenance")
					}
					return nil
				})
			}}
			svc := service{artifact: &ftpArtifactRuntime{}, txm: fakePipelineStoreTxManager{tx: db}, resolutions: deploymentresolutions.NewRepository()}
			binding, err := svc.resolveArtifactRead(t.Context(), "org", snapshot, plan)
			require.ErrorIs(t, err, tc.want)
			require.Zero(t, binding)
			require.Equal(t, tc.reads, reads)
		})
	}
}
