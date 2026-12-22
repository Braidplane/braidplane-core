package pipelinetriggers

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// A closed transaction must never look like an empty queue, missing trigger or lost claim.
type closedTriggerTransaction struct{}

func (closedTriggerTransaction) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, pgx.ErrTxClosed
}

func (closedTriggerTransaction) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return nil, pgx.ErrTxClosed
}
func (tx closedTriggerTransaction) QueryRow(context.Context, string, ...any) pgx.Row { return tx }
func (closedTriggerTransaction) Scan(...any) error                                   { return pgx.ErrTxClosed }

func TestTriggerRepositoryPreservesClosedTransactionCause(t *testing.T) {
	t.Parallel()
	ctx, db, r := t.Context(), closedTriggerTransaction{}, NewRepository()
	ref := ScheduleFireExecutionRef{TriggerSlug: "daily"}
	now := time.Date(2026, 1, 1, 8, 0, 0, 0, time.UTC)
	check := func(err error) {
		t.Helper()
		require.ErrorIs(t, err, xerror.Unexpected())
		require.ErrorIs(t, err, pgx.ErrTxClosed)
	}
	var err error
	_, err = r.ProjectEnvironmentEnabled(ctx, db, "org", "sales", "prod")
	check(err)
	_, err = r.PipelineExists(ctx, db, "org", "sales", "prod")
	check(err)
	_, err = r.DeploymentExists(ctx, db, "org", "sales", "prod", "daily")
	check(err)
	_, err = r.ResolvePinnedVersionHash(ctx, db, "org", "sales", "prod", "daily")
	check(err)
	_, err = r.CreatePipelineTrigger(ctx, db, "org", "sales", "prod", CreatePipelineTriggerParams{})
	check(err)
	_, err = r.FindPipelineTriggerBySlug(ctx, db, "org", "sales", "prod", "daily")
	check(err)
	_, err = r.ListPipelineTriggers(ctx, db, "org", "sales", "prod", model.PipelineTriggerListRequest{})
	check(err)
	_, err = r.UpdatePipelineTrigger(ctx, db, "org", "sales", "prod", "daily", UpdatePipelineTriggerParams{})
	check(err)
	check(r.DeletePipelineTrigger(ctx, db, "org", "sales", "prod", "daily"))
	_, err = r.ListDueScheduleTriggersForSystem(ctx, db)
	check(err)
	_, err = r.ListDelayedScheduleFiresForSystem(ctx, db, now)
	check(err)
	_, err = r.ClaimScheduleFire(ctx, db, ScheduleFireClaim{})
	check(err)
	_, err = r.LoadClaimedScheduleFire(ctx, db, ref)
	check(err)
	check(r.MarkScheduleFireRunning(ctx, db, ref))
	check(r.CompleteScheduleFire(ctx, db, ScheduleFireCompletion{}))
	_, err = r.ListScheduleFiresForTrigger(ctx, db, "org", "sales", "prod", "daily", model.ListRequest{})
	check(err)
	_, err = r.ClaimSchedulePreflight(ctx, db, ref, now)
	check(err)
	check(r.BindSchedulePreflightWorker(ctx, db, ref, 1))
	_, err = r.LoadPendingSchedulePreflight(ctx, db, ref, 1)
	check(err)
	check(r.SaveSchedulePreflight(ctx, db, ref, SchedulePreflightProgress{}))
	_, err = r.ListUpcomingSchedulePreflights(ctx, db, "org", "sales", "prod", "daily")
	check(err)
	_, err = r.RecordTriggerRetryAttempt(ctx, db, TriggerRetryAttemptRecord{RootRunSlug: "root", AttemptNumber: 2})
	check(err)
	_, err = r.ListTriggerRetryAttemptsForRun(ctx, db, "org", "sales", "prod", "daily")
	check(err)
	_, err = r.LoadTriggerRetryAttemptForExecution(ctx, db, "org", "sales", "prod", "daily")
	check(err)
	check(r.MarkTriggerRetryAttemptRunning(ctx, db, "org", "sales", "prod", "daily"))
	check(r.CompleteTriggerRetryAttempt(ctx, db, "org", "sales", "prod", "daily", model.PipelineTriggerRetryAttemptStatusFailed, nil, nil))
	check(r.ReconcileLogicalRunFinalizationsForSystem(ctx, db))
	_, err = r.ListPendingRunFinalizationsForSystem(ctx, db)
	check(err)
	check(r.ExcludeRefusedStandingRetryObligations(ctx, db, "org", "sales", "prod", "daily"))
	_, err = r.FenceCompletionRetryDecision(ctx, db, "org", 1)
	check(err)
	_, err = r.ListCompletionRunFinalizationsForSystem(ctx, db)
	check(err)
	check(r.SaveCompletionRetryExecution(ctx, db, "org", 1, "run", nil))
	check(r.DeferCompletionRunFinalization(ctx, db, "org", 1, "run", "pending"))
	_, err = r.ListPendingCompletionsForSystem(ctx, db)
	check(err)
	_, err = r.ListCompletionRepairsForSystem(ctx, db)
	check(err)
	check(r.AcceptCompletionSnapshot(ctx, db, "org", 1, "child", nil))
	check(r.DeferCompletionSnapshot(ctx, db, "org", 1, "pending"))
	check(r.CompleteCompletionSnapshotsForSystem(ctx, db))
	_, err = r.ListPipelineCompletionEdges(ctx, db, "org", "sales", "prod")
	check(err)
	_, err = r.LoadCompletionSnapshot(ctx, db, "org", "sales", "prod", 1)
	check(err)
	check(r.RefuseCompletionSnapshot(ctx, db, "org", 1, "disabled"))
}
