package pipelineschedulesvc

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/pipelinetriggers"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

// Standing schedules must enter through an executor that rechecks both the
// current delegated authority and each selected provider effect.
var errStandingScheduleUnavailable = xerror.New(xerror.KindForbidden, "STANDING_SCHEDULE_UNAVAILABLE", "Standing schedule execution is unavailable")

func (s *Service) refuseStandingFire(ctx context.Context, fire ClaimedScheduleFire, workerJobID int64) error {
	target := authorization.StandingTriggerTarget{
		Org: fire.Claim.OrgSlug, Project: fire.Claim.ProjectSlug, Environment: fire.Claim.EnvironmentSlug,
		Trigger: fire.Claim.TriggerSlug, Revision: fire.Claim.TriggerRevision, Pipeline: fire.Trigger.PipelineSlug,
	}
	return s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		cause, err := standingRefusal(ctx, tx, target)
		if err != nil {
			return err
		}
		if err := s.executor.CancelRefusedScheduleRun(ctx, target.Org, target.Project, target.Environment, fire.FireSlug, workerJobID, cause); err != nil {
			return err
		}
		summary := cause.Message()
		return s.repo.CompleteScheduleFire(ctx, tx, ScheduleFireCompletion{
			OrgSlug: target.Org, ProjectSlug: target.Project, EnvironmentSlug: target.Environment, TriggerSlug: target.Trigger,
			TriggerRevision: target.Revision, ScheduledFireAt: fire.Claim.ScheduledFireAt, Status: scheduleFireStatusFailed, ErrorSummary: &summary,
		})
	})
}

func (s *Service) refuseStandingRetry(ctx context.Context, attempt TriggerRetryAttempt, workerJobID int64) error {
	target := authorization.StandingTriggerTarget{
		Org: attempt.OrgSlug, Project: attempt.ProjectSlug, Environment: attempt.EnvironmentSlug,
		Trigger: attempt.TriggerSlug, Revision: attempt.TriggerRevision, Pipeline: attempt.PipelineSlug,
	}
	return s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		cause, err := standingRefusal(ctx, tx, target)
		if err != nil {
			return err
		}
		if attempt.Status != model.PipelineTriggerRetryAttemptStatusRunning {
			err := s.repo.MarkTriggerRetryAttemptRunning(ctx, tx, target.Org, target.Project, target.Environment, attempt.AttemptSlug)
			if xerror.Is(err, pipelinetriggers.ErrPipelineTriggerNotFound) {
				return nil
			}
			if err != nil {
				return err
			}
		}
		if err := s.executor.CancelRefusedScheduleRun(ctx, target.Org, target.Project, target.Environment, attempt.RunSlug, workerJobID, cause); err != nil {
			return err
		}
		summary := cause.Message()
		return s.repo.CompleteTriggerRetryAttempt(ctx, tx, target.Org, target.Project, target.Environment, attempt.AttemptSlug,
			model.PipelineTriggerRetryAttemptStatusFailed, nil, &summary)
	})
}

func standingRefusal(ctx context.Context, tx postgres.DBTX, target authorization.StandingTriggerTarget) (*xerror.Error, error) {
	_, err := authorization.CheckStandingTriggerDelegation(ctx, tx, target)
	if xerror.Is(err, authorization.ErrQueuedAuthorityLost) {
		return authorization.ErrQueuedAuthorityLost, nil
	}
	return errStandingScheduleUnavailable, err
}
