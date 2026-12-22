package pipelinesvc

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	run "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/pipelineruns"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

func TestCompletionRetryIdentityBeforeAdmission(t *testing.T) {
	t.Parallel()
	snapshot := &model.PipelineCompletionSnapshot{ID: 7, State: "accepted", ChildRunSlug: "root", PipelineSlug: "sync", VersionID: 9, VersionHash: "saved", DeploymentID: 4, DeploymentRevision: 3, ResolutionDigest: "resolution"}
	source := run.RunSourceSummary{Type: model.PipelineRunSourceTypeCompletion, RootRunSlug: "root", AttemptNumber: 2, RetryOfRunSlug: new(slug.Slug("root")), Entrypoint: model.PipelineRunSourceEntrypointScheduler, ActorType: model.EventActorTypeSystem, Summary: "Completion retry"}
	tx := &recordingPipelineGitTxManager{}
	producer := &recordingPipelineRunProducer{}
	var saved *pipelineruns.CreateRunParams
	svc := service{
		txm: tx, admission: testAdmissionService(), executionClock: fixedClock{at: time.Unix(50, 0)}, proofLinks: newTestProofLinks(), pipelineRunProducer: producer,
		runRepo: &fakeRunRepository{createRunFn: func(_ context.Context, _ postgres.DBTX, _, _, _ slug.Slug, p *pipelineruns.CreateRunParams) (*pipelineruns.PipelineRun, error) {
			saved = p
			return &pipelineruns.PipelineRun{RunSlug: p.RunSlug}, nil
		}},
	}
	for _, tc := range []struct {
		name     slug.Slug
		previous *slug.Slug
	}{
		{"root-retry-3", source.RetryOfRunSlug}, {"root-retry-2", nil},
	} {
		invalid := source
		invalid.RetryOfRunSlug = tc.previous
		args, err := svc.AcceptCompletionRetryRun(t.Context(), "org", "project", "dev", snapshot, tc.name, invalid, time.Unix(100, 0))
		require.ErrorIs(t, err, xerror.InvalidInput(xerror.PipelineRun))
		require.Zero(t, args)
	}
	require.Zero(t, tx.calls)
	scheduled := time.Unix(100, 0).UTC()
	args, err := svc.AcceptCompletionRetryRun(t.Context(), "org", "project", "dev", snapshot, "root-retry-2", source, scheduled)
	require.NoError(t, err)
	require.NotNil(t, saved)
	require.Equal(t, "root-retry-2", saved.RunSlug)
	require.Equal(t, source.RootRunSlug, saved.Source.RootRunSlug)
	require.Equal(t, source.RetryOfRunSlug, saved.Source.RetryOfRunSlug)
	require.Equal(t, 2, saved.Source.AttemptNumber)
	require.Equal(t, &snapshot.ResolutionDigest, saved.DeploymentResolutionDigest)
	require.Equal(t, scheduled, args.ScheduledAt)
	require.Equal(t, snapshot.ID, args.CompletionSnapshotID)
	require.Equal(t, args, producer.args)
}

func TestStandingCompletionOwnershipBeforeClaim(t *testing.T) {
	t.Parallel()
	now := time.Unix(100, 0).UTC()
	ctx := authorization.WithQueuedJobQueue(authorization.WithQueuedJobID(t.Context(), 42), jobs.StandingCompletionRunQueue)
	ctx = authorization.WithStandingCompletionClaim(ctx, authorization.StandingCompletionClaim{Attempt: 2, AttemptedAt: now})
	denied := authorization.ErrQueuedDelegationDenied
	for _, tc := range []struct {
		name    string
		checker artifactSnapshotChecker
		reads   int
		want    error
	}{
		{"missing checker", artifactSnapshotChecker{}, 0, xerror.InvalidInput(xerror.PipelineRun)},
		{"invalid timestamp", artifactSnapshotChecker{}, 0, xerror.Unexpected()},
		{"ownership unavailable", artifactSnapshotChecker{}, 1, xerror.Unexpected()},
		{"authority unavailable", artifactSnapshotChecker{err: context.Canceled}, 1, context.Canceled},
		{"missing origin", artifactSnapshotChecker{current: &model.PipelineCompletionSnapshot{}}, 1, denied},
		{"changed principal", artifactSnapshotChecker{current: &model.PipelineCompletionSnapshot{StandingOrigin: &model.StandingCompletionOrigin{Actor: model.UserEventActor("bob")}}}, 1, denied},
		{"rescued before refusal", artifactSnapshotChecker{err: xerror.InvalidInput(xerror.PipelineRun)}, 2, denied},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := jobs.PipelineRunExecutionArgs{StandingCompletion: true, CompletionSnapshotID: 7, Actor: model.UserEventActor("alice"), Source: run.RunSourceSummary{Type: model.PipelineRunSourceTypeCompletion}}
			var checker CompletionAuthorityChecker = tc.checker
			if tc.name == "missing checker" {
				checker = nil
			}
			if tc.name == "invalid timestamp" {
				args.AcceptedAt = time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)
			}
			reads := 0
			db := &pipelineStorageFixtureDB{query: func(sql string, params []any) pgx.Row {
				require.Contains(t, sql, "HasOwnedStandingCompletionRun")
				require.Equal(t, int64(42), params[0])
				require.Equal(t, int64(7), params[1])
				require.Equal(t, int32(2), params[3])
				reads++
				return pipelineStorageFixtureRow(func(dst []any) error {
					if tc.name == "ownership unavailable" {
						return context.Canceled
					}
					*dst[0].(*bool) = reads == 1
					return nil
				})
			}}
			svc := service{txm: fakePipelineStoreTxManager{tx: db}, admission: testAdmissionService(), executionClock: fixedClock{at: now}}
			require.ErrorIs(t, svc.ExecuteCompletionPipelineRun(ctx, args, checker), tc.want)
			require.Equal(t, tc.reads, reads)
		})
	}
}

func TestCompletionHistoryDecisionLimit(t *testing.T) {
	t.Parallel()
	for _, count := range []int{100, 101} {
		decisions := make([]model.PipelineCompletionDecision, count)
		for i := range decisions {
			decisions[i].TriggerRevision = int64(i + 1)
		}
		repo := &fakeRunRepository{
			inspectLogicalRunFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*model.PipelineRunCompletion, error) {
				return &model.PipelineRunCompletion{RootRunSlug: "root"}, nil
			},
			listCompletionDecisionsFn: func(_ context.Context, _ postgres.DBTX, _, _, _, attempt slug.Slug) ([]model.PipelineCompletionDecision, error) {
				require.Equal(t, slug.Slug("root-retry-2"), attempt)
				return decisions, nil
			},
		}
		got, err := newTestService(t, repo).GetRunCompletion(t.Context(), "org", "ops", "dev", "root-retry-2")
		require.NoError(t, err)
		require.Equal(t, count > 100, got.Truncated)
		require.Equal(t, decisions[:100], got.Children)
	}
}

func TestCompletionHistoryUnavailableEvidence(t *testing.T) {
	t.Parallel()
	for _, stage := range []string{"root", "decisions", "delivery", "parent"} {
		t.Run(stage, func(t *testing.T) {
			repo := &fakeRunRepository{
				inspectLogicalRunFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*model.PipelineRunCompletion, error) {
					if stage == "root" {
						return nil, context.Canceled
					}
					return &model.PipelineRunCompletion{RootRunSlug: "root", HasArtifactDelivery: stage == "delivery"}, nil
				},
				listCompletionDecisionsFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, slug.Slug) ([]model.PipelineCompletionDecision, error) {
					require.NotEqual(t, "root", stage)
					if stage == "decisions" {
						return nil, context.Canceled
					}
					return []model.PipelineCompletionDecision{{IsParent: true, FinalAttemptRunSlug: "parent-retry-2", ArtifactReceiptID: uuid.New()}}, nil
				},
			}
			db := &pipelineStorageFixtureDB{query: func(sql string, args []any) pgx.Row {
				require.Contains(t, sql, "InspectPipelineArtifactDelivery")
				require.Contains(t, args, map[string]string{"delivery": "root", "parent": "parent-retry-2"}[stage])
				return pipelineStorageFixtureRow(func([]any) error { return context.Canceled })
			}}
			svc := service{txm: fakePipelineStoreTxManager{tx: db}, runRepo: repo}
			_, err := svc.GetRunCompletion(t.Context(), "org", "ops", "dev", "root-retry-2")
			require.ErrorIs(t, err, context.Canceled)
		})
	}
}
