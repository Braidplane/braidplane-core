package pipelinesvc

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/pipelineruns"
	repo "github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime"
)

func TestSinkRecovery_DispatchBoundaries(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name       string
		want       error
		dispatched bool
	}{
		{"admission", context.Canceled, false},
		{"protection", context.Canceled, false},
		{"version", repo.ErrPipelineVersionNotFound, false},
		{"corrupt", nil, false},
		{"artifact", xerror.ReplayUnsafe(), false},
		{"source", nil, false},
		{"paused", ErrExecutionPaused, true},
		{"revision", ErrExecutionControlRevision, true},
		{"runtime", context.Canceled, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			actor := model.UserEventActor("alice")
			source := testRunSource(actor)
			if tc.name == "source" {
				source = pipelinerun.RunSourceSummary{}
			}
			events := &fakePipelineEventRecorder{}
			spec := testPipelineSpec()
			if tc.name == "artifact" {
				spec.Steps[0].Query.ArtifactInput = true
			}
			version := &repo.PipelineVersion{ID: 5, SpecHash: "saved", SpecJSONB: mustJSON(t, spec)}
			if tc.name == "corrupt" {
				version.SpecJSONB = []byte("{")
			}
			admission := testAdmissionService()
			if tc.name == "admission" {
				admission.CheckRunAccessFn = func(context.Context, slug.Slug) error { return tc.want }
			}
			store := &fakeServicePipelineStore{
				projectEnvironmentProtectionFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug) (*model.ProjectEnvironmentProtection, error) {
					require.NotEqual(t, "admission", tc.name)
					if tc.name == "protection" {
						return nil, tc.want
					}
					return &model.ProjectEnvironmentProtection{EnvironmentSlug: "dev"}, nil
				},
				findVersionBySpecHashFn: func(_ context.Context, _, _, _ slug.Slug, hash string) (*repo.PipelineVersion, error) {
					require.Equal(t, "saved", hash)
					if tc.name == "version" {
						return nil, tc.want
					}
					return version, nil
				},
			}
			dispatched := false
			svc := service{
				pipelineStore: store, admission: admission, txm: &recordingPipelineGitTxManager{}, proofLinks: newTestProofLinks(), executionClock: fixedClock{at: time.Unix(100, 0)}, eventProducer: eventtest.NewProducer(events),
				runRepo: &fakeRunRepository{findRunBySlugFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, string) (*pipelineruns.PipelineRun, error) {
					return &pipelineruns.PipelineRun{PipelineSlug: spec.Metadata.Slug.String(), PipelineVersionID: 5, PipelineVersionSpecHash: "saved", EnvironmentSlug: "dev", RunSlug: "prior", Status: "failed", Timeline: mustJSON(t, pipelinerun.RunTimeline{Failure: &pipelinerun.FailureContext{Side: "sink", Step: "write"}})}, nil
				}},
				runtime: &fakePipelineRuntime{recoverFn: func(context.Context, pipelineruntime.ReplayRequest) (*pipelineruntime.RunOutcome, error) {
					dispatched = true
					require.Len(t, events.calls, 1)
					return nil, tc.want
				}},
			}
			run, err := svc.RecoverRun(t.Context(), "org", "project", "dev", "prior", nil, actor, source)
			require.Nil(t, run)
			require.Error(t, err)
			if tc.want != nil {
				require.True(t, xerror.Is(err, tc.want), "%v", err)
			}
			require.Equal(t, tc.dispatched, dispatched)
			if !dispatched {
				require.Empty(t, events.calls)
			}
		})
	}
}

func TestCheckpointBootstrap_StopsBeforeCheckpointWrite(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"empty", "access", "deployment", "protection", "version", "resolver", "prepare", "count", "seed", "missing", "revision", "lock"} {
		t.Run(name, func(t *testing.T) {
			spec := testPipelineSpec()
			seeds := map[slug.Slug]json.RawMessage{"fetch-users": []byte(`{"value":7}`)}
			if name == "empty" {
				seeds = nil
			}
			if name == "seed" {
				seeds["fetch-users"] = []byte(`{"cursor":"wrong"}`)
			}
			admission := testAdmissionService()
			if name == "access" {
				admission.CheckWriteAccessFn = func(context.Context, slug.Slug) error { return context.Canceled }
			}
			store := &fakeServicePipelineStore{
				findDeploymentFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*repo.PipelineDeployment, error) {
					require.NotContains(t, []string{"empty", "access"}, name)
					if name == "deployment" {
						return nil, context.Canceled
					}
					return &repo.PipelineDeployment{ID: 1, Revision: 3, CurrentVersionID: 7, CurrentVersionSpecHash: "current"}, nil
				},
				projectEnvironmentProtectionFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug) (*model.ProjectEnvironmentProtection, error) {
					if name == "protection" {
						return nil, context.Canceled
					}
					return &model.ProjectEnvironmentProtection{EnvironmentSlug: "dev"}, nil
				},
				findVersionBySpecHashFn: func(_ context.Context, _, _, _ slug.Slug, hash string) (*repo.PipelineVersion, error) {
					require.Equal(t, "current", hash)
					if name == "version" {
						return nil, context.Canceled
					}
					return &repo.PipelineVersion{ID: 7, SpecJSONB: mustJSON(t, spec)}, nil
				},
			}
			resolver := &fakeDataSourceRefResolver{}
			if name == "resolver" {
				resolver.err = context.Canceled
			}
			runtime := &fakePipelineRuntime{prepareBootstrapFn: func(_ context.Context, r pipelineruntime.RunRequest) ([]pipelinerun.IncrementalCheckpointLookup, error) {
				require.Equal(t, int64(7), r.PipelineVersionID)
				if name == "prepare" {
					return nil, context.Canceled
				}
				if name == "count" {
					return []pipelinerun.IncrementalCheckpointLookup{}, nil
				}
				return []pipelinerun.IncrementalCheckpointLookup{{SourceStepSlug: "fetch-users", DataSourceSlug: "acme-postgres", CheckpointKind: "watermark", OperationType: "sql"}}, nil
			}}
			locked := false
			db := &pipelineStorageFixtureDB{query: func(sql string, _ []any) pgx.Row {
				require.Contains(t, sql, "LockCheckpointBootstrapDeployment")
				locked = true
				return pipelineStorageFixtureRow(func(dst []any) error {
					switch name {
					case "missing":
						return pgx.ErrNoRows
					case "revision":
						*(dst[0].(*int)) = 1
						*(dst[1].(*int64)) = 4
						*(dst[2].(*int64)) = 7
						return nil
					default:
						return context.Canceled
					}
				})
			}}
			svc := service{pipelineStore: store, admission: admission, dataSourceRefResolver: resolver, runtime: runtime, txm: fakePipelineStoreTxManager{tx: db}, executionClock: fixedClock{at: time.Unix(100, 0)}}
			err := svc.BootstrapCheckpoints(t.Context(), "org", "project", "dev", spec.Metadata.Slug, "request", nil, model.UserEventActor("alice"), nil, seeds)
			require.Equal(t, name == "missing" || name == "revision" || name == "lock", locked)
			switch name {
			case "missing", "revision":
				require.ErrorIs(t, err, ErrPipelineDeploymentConflict)
			case "empty", "count":
				require.ErrorIs(t, err, xerror.InvalidInput(xerror.PipelineCheckpoint))
			case "seed":
				require.ErrorIs(t, err, xerror.InvalidInput(xerror.PipelineRun))
			default:
				require.ErrorIs(t, err, context.Canceled)
			}
		})
	}
}

func TestCompletionRun_Acceptance(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"already accepted", "invalid actor", "storage", "queue", "accepted"} {
		t.Run(name, func(t *testing.T) {
			snapshot := &model.PipelineCompletionSnapshot{ID: 3, PipelineSlug: "report", State: "pending", VersionID: 8, VersionHash: "selected", DeploymentID: 5, DeploymentRevision: 4, ResolutionDigest: "resolution"}
			if name == "already accepted" {
				snapshot.State = "accepted"
			}
			if name == "invalid actor" {
				snapshot.StandingOrigin = &model.StandingCompletionOrigin{}
			}
			producer := &recordingPipelineRunProducer{}
			if name == "queue" {
				producer.err = context.Canceled
			}
			txm := &recordingPipelineGitTxManager{}
			var saved *pipelineruns.CreateRunParams
			svc := service{
				txm: txm, admission: testAdmissionService(), executionClock: fixedClock{at: time.Unix(100, 0)}, proofLinks: newTestProofLinks(), pipelineRunProducer: producer,
				runRepo: &fakeRunRepository{createRunFn: func(_ context.Context, _ postgres.DBTX, _, _, _ slug.Slug, p *pipelineruns.CreateRunParams) (*pipelineruns.PipelineRun, error) {
					saved = p
					if name == "storage" {
						return nil, context.Canceled
					}
					return &pipelineruns.PipelineRun{RunSlug: p.RunSlug}, nil
				}},
			}
			args, err := svc.AcceptCompletionRun(t.Context(), "org", "project", "dev", snapshot)
			switch name {
			case "already accepted":
				require.ErrorIs(t, err, xerror.InvalidInput(xerror.PipelineTrigger))
			case "invalid actor":
				require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
			case "storage", "queue":
				require.ErrorIs(t, err, context.Canceled)
				require.ErrorIs(t, txm.rollbackErr, context.Canceled)
			default:
				require.NoError(t, err)
			}
			if name == "already accepted" || name == "invalid actor" {
				require.Nil(t, saved)
				require.Zero(t, txm.calls)
				return
			}
			require.NotNil(t, saved)
			require.Equal(t, &snapshot.ResolutionDigest, saved.DeploymentResolutionDigest)
			require.Equal(t, snapshot.VersionID, saved.PipelineVersionID)
			require.Equal(t, "completion-3", saved.RunSlug)
			if name == "storage" {
				require.Zero(t, producer.args)
				return
			}
			require.Equal(t, args, producer.args)
			require.Equal(t, slug.Slug(saved.RunSlug), args.Source.RootRunSlug)
			require.Equal(t, snapshot.ID, args.CompletionSnapshotID)
		})
	}
}

func TestQueuedTriggerIntake_RetainedRunGuards(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	now := time.Unix(100, 0)
	for _, tc := range []struct {
		name             string
		lookup, expected error
	}{
		{"missing", pipelineruns.ErrRunNotFound, nil},
		{"read", context.Canceled, context.Canceled},
		{"terminal", nil, nil},
		{"corrupt", nil, xerror.Unexpected()},
		{"admitted", nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := &pipelineruns.PipelineRun{Status: "running", PipelineSlug: "report", Timeline: mustJSON(t, pipelinerun.RunTimeline{Revision: 1})}
			if tc.name == "terminal" {
				row.Status = "failed"
			}
			if tc.name == "corrupt" {
				row.Status = "queued"
				row.Timeline = []byte("{")
			}
			runs := &fakeRunRepository{
				findRunBySlugFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, string) (*pipelineruns.PipelineRun, error) {
					return row, tc.lookup
				},
				markRunRunningFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, slug.Slug, string, time.Time, json.RawMessage) (*pipelineruns.PipelineRun, error) {
					t.Fatal("unexpected restart")
					return nil, errFakeRepositoryMethodNotUsed
				},
				completeRunFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, string, *pipelineruns.CompleteRunParams) (*pipelineruns.PipelineRun, error) {
					t.Fatal("unexpected completion")
					return nil, errFakeRepositoryMethodNotUsed
				},
			}
			svc := service{txm: &recordingPipelineGitTxManager{}, runRepo: runs}
			for _, err := range []error{svc.StartQueuedRun(ctx, "org", "project", "dev", "run", now), svc.FailUnadmittedRun(ctx, "org", "project", "dev", "run")} {
				if tc.expected == nil {
					require.NoError(t, err)
				} else {
					require.ErrorIs(t, err, tc.expected)
				}
			}
			if tc.lookup != nil {
				err := svc.CancelRefusedScheduleRun(ctx, "org", "project", "dev", "run", 7, context.Canceled)
				if tc.expected == nil {
					require.NoError(t, err)
				} else {
					require.ErrorIs(t, err, tc.expected)
				}
			}
		})
	}
}

func TestQueuedTriggerIntake_WorkerFailures(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	now := time.Unix(100, 0)
	runs := &fakeRunRepository{
		listInterruptedFn: func(_ context.Context, _ postgres.DBTX, cutoff time.Time) ([]pipelineruns.InterruptedRun, error) {
			require.Equal(t, now.Add(-pipelinerun.WorkerObservationStaleAfter), cutoff)
			return []pipelineruns.InterruptedRun{{OrgSlug: "org", ProjectSlug: "project", EnvironmentSlug: "dev", RunSlug: "run"}}, nil
		},
		findRunBySlugFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, string) (*pipelineruns.PipelineRun, error) {
			return nil, context.Canceled
		},
		createRunFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, *pipelineruns.CreateRunParams) (*pipelineruns.PipelineRun, error) {
			return nil, pipelineruns.ErrRunAlreadyExists
		},
	}
	svc := service{txm: &recordingPipelineGitTxManager{}, runRepo: runs}
	source := pipelinerun.RunSourceSummary{Type: model.PipelineRunSourceTypeSchedule}
	require.ErrorIs(t, svc.AcceptQueuedRun(ctx, "org", "project", "dev", "report", "run", source, now, 0), xerror.InvalidInput(xerror.PipelineRun))
	require.ErrorIs(t, svc.StartQueuedRun(ctx, "org", "project", "dev", "run", time.Time{}), xerror.InvalidInput(xerror.PipelineRun))
	require.ErrorIs(t, svc.ReconcileInterruptedRuns(ctx, time.Time{}), xerror.InvalidInput(xerror.PipelineRun))
	require.ErrorIs(t, svc.AcceptQueuedRun(ctx, "org", "project", "dev", "report", "run", source, now, 1), context.Canceled)
	require.ErrorIs(t, svc.EnsureQueuedTriggerRun(ctx, "org", "project", "dev", "report", "run", source, now, 1), context.Canceled)
	require.ErrorIs(t, svc.ReconcileInterruptedRuns(ctx, now), context.Canceled)
	runs.listInterruptedFn = func(context.Context, postgres.DBTX, time.Time) ([]pipelineruns.InterruptedRun, error) {
		return nil, context.DeadlineExceeded
	}
	require.ErrorIs(t, svc.ReconcileInterruptedRuns(ctx, now), context.DeadlineExceeded)
}
