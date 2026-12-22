package authorization

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
)

func TestStandingScheduleOwnership(t *testing.T) {
	ctx := t.Context()
	target := StandingTriggerTarget{Org: "tenant", Project: "sales", Environment: "test", Trigger: "daily", Pipeline: "report", Revision: 2}
	actor := model.UserEventActor("reader")
	scheduled := WithStandingSchedulePublication(ctx, target, "run", 9, actor)
	retry := WithStandingScheduleRetryPublication(ctx, target, "attempt", "run", 9, actor)
	failed := xerror.Wrapf("ownership lookup failed")
	pin := "FindOwnedStandingSchedulePin"
	for _, tc := range []struct {
		ctx   context.Context
		steps []grantStep
		want  error
	}{
		{ctx, nil, ErrQueuedDelegationDenied},
		{scheduled, []grantStep{{pin, pgx.ErrNoRows}}, ErrQueuedDelegationDenied},
		{scheduled, []grantStep{{pin, dbgen.FindOwnedStandingSchedulePinRow{PinnedVersionHash: pgtype.Text{String: "version", Valid: true}}}}, ErrQueuedAuthorityLost},
		{retry, []grantStep{{"FindOwnedStandingScheduleRetry", failed}}, failed},
	} {
		capture, err := FindStandingSchedulePin(tc.ctx, grantSequence(t, tc.steps...), "version")
		require.ErrorIs(t, err, tc.want)
		require.Empty(t, capture)
	}
	for _, tc := range []struct {
		ctx   context.Context
		steps []grantStep
		want  error
	}{
		{scheduled, []grantStep{{"HasOwnedStandingScheduleRun", failed}}, failed},
		{scheduled, []grantStep{{"HasOwnedStandingScheduleRun", true}, {"FindStandingTriggerDelegation", pgx.ErrNoRows}}, ErrQueuedAuthorityLost},
		{WithStandingCompletionPublication(ctx, 9, nil), nil, ErrQueuedDelegationDenied},
	} {
		err := RunQueuedPublication(tc.ctx, grantSequence(t, tc.steps...), func(context.Context, postgres.DBTX) error { t.Fatal("published without ownership"); return nil })
		require.ErrorIs(t, err, tc.want)
	}
	requeue := func(result any) error {
		return RequeueStandingScheduleRetry(ctx, grantSequence(t, grantStep{"RequeueOwnedUnstartedStandingScheduleRetry", result}), "attempt", "run", 9)
	}
	require.ErrorIs(t, requeue(failed), failed)
	require.ErrorContains(t, requeue("UPDATE 0"), "no longer an unstarted owned attempt")
	require.NoError(t, requeue("UPDATE 1"))
}

func TestStandingTriggerGrantRevision(t *testing.T) {
	target := StandingTriggerTarget{Org: "tenant", Project: "sales", Environment: "test", Trigger: "daily", Pipeline: "report", Revision: 2}
	const op = "updatePipelineTrigger"
	ctx := grantContext(t, op)
	failed := xerror.Wrapf("trigger unavailable")
	require.ErrorIs(t, SaveReviewedStandingTriggerDelegation(ctx, nil, target, StandingScheduleDeployment{ID: 1, Revision: 2}), ErrQueuedDelegationDenied)
	require.ErrorIs(t, SaveStandingTriggerDelegation(ctx, grantSequence(t, grantToken()), target, op), ErrQueuedAuthorityLost)
	require.ErrorIs(t, SaveStandingTriggerDelegation(ctx, grantSequence(t, grantToken(op), grantStep{"SaveStandingTriggerDelegation", failed}), target, op), failed)
	row := dbgen.FindStandingTriggerDelegationRow{UserSlug: "reader", PrincipalID: "member:1", Operation: op, OperationScopeKey: DelegationScopeKey(SourceDelegatedUser, op), TriggerID: 3, PipelineID: 4, CurrentRevision: pgtype.Bool{Valid: true, Bool: true}}
	lookup := grantStep{"FindStandingTriggerDelegation", row}
	for _, steps := range [][]grantStep{{{lookup.query, failed}}, {lookup, {"ResolveAuthorizationFacts", failed}}} {
		principal, err := CheckStandingTriggerDelegation(ctx, grantSequence(t, steps...), target)
		require.ErrorIs(t, err, failed)
		require.Empty(t, principal)
	}
	principal, err := CheckStandingPreflightSchemaAccess(ctx, grantSequence(t, lookup), target, "repo", 4)
	require.ErrorIs(t, err, ErrQueuedAuthorityLost)
	require.Empty(t, principal)
	origin := model.StandingCompletionOrigin{TriggerID: 3, UpstreamPipeline: "upstream", UpstreamPipelineID: 1, DownstreamPipelineID: 5}
	lock := "LockStandingCompletionRevision"
	for _, tc := range []struct {
		origin model.StandingCompletionOrigin
		steps  []grantStep
		want   error
	}{
		{model.StandingCompletionOrigin{}, nil, ErrQueuedAuthorityLost},
		{origin, []grantStep{{lock, failed}}, failed},
		{origin, []grantStep{{lock, 3}, lookup}, ErrQueuedAuthorityLost},
	} {
		p, err := CheckStandingCompletionDelegation(ctx, grantSequence(t, tc.steps...), target, tc.origin)
		require.ErrorIs(t, err, tc.want)
		require.Empty(t, p)
	}
	allowed, err := CanCapturedStandingCompletionAuthority(ctx, model.CompletionAuthoritySnapshot{PrincipalID: "member:1"}, "member:2")
	require.NoError(t, err)
	require.False(t, allowed)
}

func TestStandingPreflightOwnershipFailures(t *testing.T) {
	ctx := t.Context()
	failed := xerror.Wrapf("ownership unavailable")
	require.ErrorIs(t, BindStandingPreflightSchemaJob(ctx, nil, StandingPreflightWorker{}, 9, "repo", 0, nil), ErrQueuedDelegationDenied)
	require.False(t, standingSchemaActorMatches([]byte("{"), model.SystemEventActor()))
	lookup := "LookupOwnedStandingPreflightSchemaJob"
	for _, steps := range [][]grantStep{{{lookup, failed}}, {{lookup, pgx.ErrNoRows}, {"HasCurrentStandingPreflightSchemaAttempt", failed}}} {
		p, err := CheckStandingPreflightSchemaJob(ctx, grantSequence(t, steps...), 9, []byte("{}"))
		require.ErrorIs(t, err, failed)
		require.Empty(t, p)
	}
	require.ErrorIs(t, RefuseStandingSchemaJobAsNative(ctx, grantSequence(t, grantStep{"HasStandingPreflightSchemaJob", failed}), 9), failed)
}

func TestStandingGrantWebhookOwnership(t *testing.T) {
	target := StandingWebhookTarget{DeliveryRecordID: 2}
	actor := model.UserEventActor("reader")
	ctx := WithStandingWebhookPublication(t.Context(), target, 9, actor)
	_, err := FindStandingWebhookDeployment(ctx, nil, "version")
	require.ErrorIs(t, err, ErrQueuedDelegationDenied)
	target.Attempt = 1
	failed := xerror.Wrapf("delivery unavailable")
	ctx = WithStandingWebhookPublication(t.Context(), target, 9, actor)
	capture, err := FindStandingWebhookDeployment(ctx, grantSequence(t, grantStep{"FindOwnedStandingWebhookRun", failed}), "version")
	require.ErrorIs(t, err, failed)
	require.Empty(t, capture)
}
