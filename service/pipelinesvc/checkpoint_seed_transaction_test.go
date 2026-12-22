package pipelinesvc

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	run "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/incrementalcheckpoints"
	"github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/service/datasourcerefssvc"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime"
)

type checkpointSeedJournal struct {
	incrementalcheckpoints.Repository
	failAt string
	calls  []string
	seeds  []run.IncrementalCheckpointTransition
}

func (j *checkpointSeedJournal) record(operation string, step slug.Slug) error {
	call := operation + " " + step.String()
	j.calls = append(j.calls, call)
	if call == j.failAt {
		return &pgconn.PgError{Code: "40P01"}
	}
	return nil
}

func (j *checkpointSeedJournal) EnsureCommitLock(_ context.Context, _ postgres.DBTX, _, _, _ slug.Slug, lookup run.IncrementalCheckpointLookup) error {
	return j.record("ensure", lookup.SourceStepSlug)
}

func (j *checkpointSeedJournal) LockCommit(_ context.Context, _ postgres.DBTX, _, _, _ slug.Slug, lookup run.IncrementalCheckpointLookup) error {
	return j.record("lock", lookup.SourceStepSlug)
}

func (j *checkpointSeedJournal) BootstrapInitial(_ context.Context, _ postgres.DBTX, _, _, _ slug.Slug, seed run.IncrementalCheckpointTransition) error {
	j.seeds = append(j.seeds, seed)
	return j.record("seed", seed.Lookup.SourceStepSlug)
}

type checkpointSeedBinding struct{ fakeDataSourceRefResolver }

func (*checkpointSeedBinding) ResolvePipelineDataSourceRefs(_ context.Context, _, _, _ slug.Slug, pipeline *spec.Pipeline) (*datasourcerefssvc.ResolvedPipeline, error) {
	return &datasourcerefssvc.ResolvedPipeline{Pipeline: pipeline, Resolutions: []model.ResolvedPipelineDataSourceRef{{RefSlug: "primary", DataSourceSlug: "warehouse"}}}, nil
}

func TestCheckpointSeedTransactionFencesPartialWrites(t *testing.T) {
	t.Parallel()
	order := []string{"ensure accounts", "lock accounts", "seed accounts", "ensure users", "lock users", "seed users"}
	for _, tc := range []struct {
		stage string
		calls int
		want  error
	}{
		{"invalid input", 0, xerror.InvalidInput(xerror.PipelineRun)},
		{"missing binding", 0, ErrPipelineDeploymentConflict},
		{"binding read", 0, context.Canceled},
		{"ensure users", 4, ErrPipelineDeploymentConflict},
		{"lock users", 5, ErrPipelineDeploymentConflict},
		{"seed users", 6, ErrPipelineDeploymentConflict},
		{"audit", 6, context.Canceled},
	} {
		t.Run(tc.stage, func(t *testing.T) {
			seeds := map[slug.Slug]json.RawMessage{"users": []byte(`{"value":7}`), "accounts": []byte(`{"value":2}`)}
			journal := &checkpointSeedJournal{failAt: tc.stage}
			db := &pipelineStorageFixtureDB{query: func(sql string, _ []any) pgx.Row {
				if strings.Contains(sql, "LockDeploymentPreviewBinding") {
					return pipelineStorageFixtureRow(func([]any) error {
						if tc.stage == "missing binding" {
							return pgx.ErrNoRows
						}
						return context.Canceled
					})
				}
				require.Contains(t, sql, "LockCheckpointBootstrapDeployment")
				return pipelineStorageFixtureRow(func(dst []any) error {
					*dst[0].(*int) = 1
					*dst[1].(*int64) = 3
					*dst[2].(*int64) = 7
					return nil
				})
			}}
			tx := &recordingPipelineGitTxManager{tx: db}
			events := &fakePipelineEventRecorder{err: context.Canceled}
			pipeline := testPipelineSpec()
			svc := service{
				txm: tx, checkpoints: journal, admission: testAdmissionService(), executionClock: fixedClock{at: time.Unix(100, 0)}, eventProducer: eventtest.NewProducer(events),
				pipelineStore: &fakeServicePipelineStore{
					findDeploymentFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*pipelines.PipelineDeployment, error) {
						return &pipelines.PipelineDeployment{ID: 1, Revision: 3, CurrentVersionID: 7, CurrentVersionSpecHash: "saved"}, nil
					},
					projectEnvironmentProtectionFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug) (*model.ProjectEnvironmentProtection, error) {
						return &model.ProjectEnvironmentProtection{EnvironmentSlug: "dev"}, nil
					},
					findVersionBySpecHashFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, string) (*pipelines.PipelineVersion, error) {
						return &pipelines.PipelineVersion{ID: 7, SpecJSONB: mustJSON(t, pipeline)}, nil
					},
				},
				runtime: &fakePipelineRuntime{prepareBootstrapFn: func(context.Context, pipelineruntime.RunRequest) ([]run.IncrementalCheckpointLookup, error) {
					return []run.IncrementalCheckpointLookup{{SourceStepSlug: "users", DataSourceSlug: "warehouse", CheckpointKind: "watermark", OperationType: "sql"}, {SourceStepSlug: "accounts", DataSourceSlug: "warehouse", CheckpointKind: "watermark", OperationType: "sql"}}, nil
				}},
			}
			var input map[string]any
			if tc.stage == "invalid input" {
				input = map[string]any{"invalid key": 1}
			}
			if tc.stage == "missing binding" || tc.stage == "binding read" {
				svc.dataSourceRefResolver = &checkpointSeedBinding{}
			}
			err := svc.BootstrapCheckpoints(t.Context(), "org", "ops", "dev", pipeline.Metadata.Slug, "seed-request", nil, model.UserEventActor("alice"), input, seeds)
			require.ErrorIs(t, err, tc.want)
			if input != nil {
				require.Zero(t, tx.calls)
				return
			}
			require.Error(t, tx.rollbackErr)
			require.Equal(t, order[:tc.calls], append([]string{}, journal.calls...))
			for _, seed := range journal.seeds {
				require.Equal(t, "seed-request", seed.ObservedRunSlug)
				require.JSONEq(t, string(seeds[seed.Lookup.SourceStepSlug]), string(seed.ObservedUpperBound))
			}
			if tc.stage == "audit" {
				require.Len(t, events.calls, 1)
			} else {
				require.Empty(t, events.calls)
			}
		})
	}
}
