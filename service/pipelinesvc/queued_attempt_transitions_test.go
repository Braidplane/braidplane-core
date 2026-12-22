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
	run "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/pipelineruns"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

func TestQueuedAttemptStartLosesClaim(t *testing.T) {
	t.Parallel()
	at := time.Unix(100, 0).UTC()
	writes := 0
	svc := service{txm: fakePipelineStoreTxManager{}, runRepo: &fakeRunRepository{
		findRunBySlugFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, string) (*pipelineruns.PipelineRun, error) {
			return &pipelineruns.PipelineRun{PipelineSlug: "sync", Status: "queued", Timeline: mustJSON(t, run.RunTimeline{Revision: 3})}, nil
		},
		markRunRunningFn: func(_ context.Context, _ postgres.DBTX, org, project, env, pipeline slug.Slug, attempt string, started time.Time, raw json.RawMessage) (*pipelineruns.PipelineRun, error) {
			writes++
			require.Equal(t, []slug.Slug{"org", "ops", "dev", "sync"}, []slug.Slug{org, project, env, pipeline})
			require.Equal(t, "retry", attempt)
			require.Equal(t, at, started)
			var timeline run.RunTimeline
			require.NoError(t, json.Unmarshal(raw, &timeline))
			require.EqualValues(t, 3, timeline.Revision)
			require.Equal(t, []run.TimelineEvent{{Type: pipelineRunEventStarted, Status: "running", At: at}}, timeline.Events)
			return nil, pipelineruns.ErrRunNotFound
		},
	}}
	require.NoError(t, svc.StartQueuedRun(t.Context(), "org", "ops", "dev", "retry", at))
	require.ErrorIs(t, svc.StartQueuedRun(t.Context(), "org", "ops", "dev", "retry", at.AddDate(10000, 0, 0)), xerror.Unexpected())
	require.Equal(t, 1, writes)
}

func TestQueuedAttemptRefusalUsesStandingWebhookOwner(t *testing.T) {
	t.Parallel()
	ctx := authorization.WithQueuedJobQueue(t.Context(), jobs.StandingWebhookDeliveryQueue)
	reads := 0
	db := &pipelineStorageFixtureDB{query: func(sql string, args []any) pgx.Row {
		reads++
		require.Contains(t, sql, "FindPipelineRunByRunSlug")
		require.Equal(t, []any{slug.Slug("org"), slug.Slug("ops"), slug.Slug("dev"), "attempt", int64(42)}, args)
		return pipelineStorageFixtureRow(func([]any) error { return pgx.ErrNoRows })
	}}
	svc := service{txm: fakePipelineStoreTxManager{tx: db}}
	require.NoError(t, svc.CancelRefusedReplayRun(ctx, "org", "ops", "dev", "attempt", 42, authorization.ErrQueuedAuthorityLost))
	require.Equal(t, 1, reads)
}

type pauseRevisionStore struct {
	pipelineStorageFixtureDB
	failAt string
	writes int
}

func (s *pauseRevisionStore) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	s.writes++
	if s.failAt != "" && strings.Contains(sql, s.failAt) {
		return pgconn.CommandTag{}, context.Canceled
	}
	return pgconn.NewCommandTag("UPDATE 0"), nil
}

func TestExecutionPauseRevisionConflict(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, failAt  string
		expected      int64
		writes, reads int
		want          error
	}{
		{"negative", "", -1, 0, 0, xerror.InvalidInput(xerror.Pipeline)},
		{"initialize", "EnsurePipelineExecutionControl", 1, 1, 0, context.Canceled},
		{"update", "SetPipelineExecutionControl", 1, 2, 0, context.Canceled},
		{"inspect", "InspectPipelineExecutionControl", 1, 2, 1, context.Canceled},
		{"future", "", 3, 2, 1, ErrExecutionControlRevision},
		{"resumed", "", 1, 2, 1, ErrExecutionControlRevision},
		{"already paused", "", 1, 2, 2, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &pauseRevisionStore{failAt: tc.failAt}
			reads := 0
			store.query = func(sql string, _ []any) pgx.Row {
				reads++
				require.Contains(t, sql, "InspectPipelineExecutionControl")
				return pipelineStorageFixtureRow(func(dst []any) error {
					if tc.failAt != "" {
						return context.Canceled
					}
					*dst[0].(*bool) = tc.name != "resumed"
					*dst[1].(*int64) = 2
					*dst[9].(*[]byte) = []byte("[]")
					return nil
				})
			}
			svc := service{txm: fakePipelineStoreTxManager{tx: store}}
			state, err := svc.SetExecutionControl(t.Context(), ExecutionScope{Org: "org", Project: "ops", Environment: "dev", Pipeline: "sync"}, tc.expected, true, model.UserEventActor("alice"))
			require.ErrorIs(t, err, tc.want)
			require.Equal(t, tc.writes, store.writes)
			require.Equal(t, tc.reads, reads)
			if tc.want != nil {
				require.Nil(t, state)
				return
			}
			require.True(t, state.Paused)
			require.EqualValues(t, 2, state.Revision)
		})
	}
}

func TestQueuedAttemptReconciliationStopsOnLostProgressRead(t *testing.T) {
	t.Parallel()
	tx := &recordingPipelineGitTxManager{}
	now := time.Unix(100, 0).UTC()
	reads := 0
	svc := service{txm: tx, executionClock: fixedClock{at: now}, runRepo: &fakeRunRepository{
		listInterruptedFn: func(context.Context, postgres.DBTX, time.Time) ([]pipelineruns.InterruptedRun, error) {
			return []pipelineruns.InterruptedRun{{OrgSlug: "org", ProjectSlug: "ops", EnvironmentSlug: "dev", RunSlug: "prior"}, {RunSlug: "later"}}, nil
		},
		findRunBySlugFn: func(_ context.Context, _ postgres.DBTX, _, _, _ slug.Slug, attempt string) (*pipelineruns.PipelineRun, error) {
			reads++
			require.Equal(t, "prior", attempt)
			if reads == 1 {
				return &pipelineruns.PipelineRun{PipelineSlug: "sync", RunSlug: attempt, StartedAt: now.Add(-time.Hour)}, nil
			}
			return nil, context.Canceled
		},
	}}
	require.ErrorIs(t, svc.ReconcileInterruptedRuns(t.Context(), now), context.Canceled)
	require.Equal(t, 2, reads)
	require.ErrorIs(t, tx.rollbackErr, context.Canceled)
}
