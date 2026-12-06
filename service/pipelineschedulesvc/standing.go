package pipelineschedulesvc

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/pipelinetriggers"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/notificationsvc"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
)

// Standing schedules must enter through an executor that rechecks both the
// current delegated authority and each selected provider effect.
var errStandingScheduleUnavailable = xerror.New(xerror.KindForbidden, "STANDING_SCHEDULE_UNAVAILABLE", "Standing schedule execution is unavailable")

func standingScheduleTarget(trigger DueScheduleTrigger) authorization.StandingTriggerTarget {
	return authorization.StandingTriggerTarget{
		Org: trigger.OrgSlug, Project: trigger.ProjectSlug, Environment: trigger.EnvironmentSlug,
		Trigger: trigger.TriggerSlug, Revision: trigger.TriggerRevision, Pipeline: trigger.PipelineSlug,
	}
}

func (s *Service) executeStandingFire(ctx context.Context, fire ClaimedScheduleFire, workerJobID int64) error {
	target := standingScheduleTarget(fire.Trigger)
	var principal authorization.DelegatedPrincipal
	err := s.txm.RunInTx(postgres.WithConsistentSnapshot(ctx), func(ctx context.Context, tx postgres.DBTX) error {
		var err error
		principal, err = authorization.CheckStandingScheduleRun(ctx, tx, target, fire.FireSlug, workerJobID)
		if xerror.Is(err, authorization.ErrQueuedAuthorityLost) {
			return s.finishRefusedStandingFire(ctx, tx, fire, workerJobID, authorization.ErrQueuedAuthorityLost, false)
		}
		if err != nil {
			return err
		}
		return s.markClaimedScheduleFireRunning(ctx, tx, fire, s.clock.Now().UTC())
	})
	if xerror.Is(err, pipelinetriggers.ErrPipelineTriggerNotFound) {
		return nil
	}
	if err != nil || principal.PrincipalID == "" {
		return err
	}

	actor := principal.EventActor()
	runCtx := authorization.WithStandingSchedulePublication(ctx, target, fire.FireSlug, workerJobID, actor)
	run, runErr := s.executeClaimedFire(runCtx, fire, actor)
	if xerror.Is(runErr, authorization.ErrQueuedDelegationDenied) {
		return runErr
	}
	if run == nil && xerror.Is(runErr, authorization.ErrQueuedAuthorityLost) {
		return s.txm.RunInTx(postgres.WithConsistentSnapshot(ctx), func(ctx context.Context, tx postgres.DBTX) error {
			_, err := authorization.CheckStandingScheduleRun(ctx, tx, target, fire.FireSlug, workerJobID)
			if err != nil && !xerror.Is(err, authorization.ErrQueuedAuthorityLost) {
				return err
			}
			return s.finishRefusedStandingFire(ctx, tx, fire, workerJobID, runErr, true)
		})
	}
	if run == nil {
		if runErr == nil {
			return xerror.Unexpected().Detail("standing schedule completed without a run")
		}
		retained, err := s.executor.GetRun(ctx, target.Org, target.Project, target.Environment, fire.FireSlug.String())
		if err != nil && !xerror.Is(err, pipelinesvc.ErrPipelineRunNotFound) {
			return xerror.Join(runErr, err)
		}
		// Let fenced reconciliation close an admitted attempt and link its exact run.
		if retained != nil && (retained.Timeline.Revision > 0 || retained.Metadata.Status == "succeeded" ||
			retained.Metadata.Status == "failed" || retained.Metadata.Status == "canceled") {
			return runErr
		}
	}
	if err := s.completeStandingFire(ctx, fire, run, runErr); err != nil {
		return err
	}
	if run == nil {
		return runErr
	}
	return nil
}

func (s *Service) finishRefusedStandingFire(ctx context.Context, tx postgres.DBTX, fire ClaimedScheduleFire, workerJobID int64, cause error, retainRunLink bool) error {
	target := standingScheduleTarget(fire.Trigger)
	if err := s.executor.CancelRefusedScheduleRun(ctx, target.Org, target.Project, target.Environment, fire.FireSlug, workerJobID, cause); err != nil {
		return err
	}
	var runSlug *string
	if retainRunLink {
		run, err := s.executor.GetRun(ctx, target.Org, target.Project, target.Environment, fire.FireSlug.String())
		if err != nil && !xerror.Is(err, pipelinesvc.ErrPipelineRunNotFound) {
			return err
		}
		if run != nil && run.Metadata.Status == "canceled" {
			runSlug = &run.Metadata.RunSlug
		}
	}
	summary := authorization.ErrQueuedAuthorityLost.Message()
	return s.repo.CompleteScheduleFire(ctx, tx, ScheduleFireCompletion{
		OrgSlug: target.Org, ProjectSlug: target.Project, EnvironmentSlug: target.Environment, TriggerSlug: target.Trigger,
		TriggerRevision: target.Revision, ScheduledFireAt: fire.Claim.ScheduledFireAt, Status: scheduleFireStatusFailed, RunSlug: runSlug, ErrorSummary: &summary,
	})
}

func (s *Service) refuseStandingRetry(ctx context.Context, attempt TriggerRetryAttempt, workerJobID int64) error {
	target := authorization.StandingTriggerTarget{
		Org: attempt.OrgSlug, Project: attempt.ProjectSlug, Environment: attempt.EnvironmentSlug,
		Trigger: attempt.TriggerSlug, Revision: attempt.TriggerRevision, Pipeline: attempt.PipelineSlug,
	}
	return s.txm.RunInTx(postgres.WithConsistentSnapshot(ctx), func(ctx context.Context, tx postgres.DBTX) error {
		_, _, checkErr := authorization.CheckStandingScheduleRetry(ctx, tx, target, attempt.AttemptSlug, attempt.RunSlug, workerJobID)
		if xerror.Is(checkErr, authorization.ErrQueuedDelegationDenied) {
			return checkErr
		}
		cause, err := standingRefusal(checkErr)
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
		return s.finishRefusedStandingRetry(ctx, tx, attempt, cause.Message())
	})
}

// Finalize the retained owner fire even if its failed or canceled run has an uncertain provider outcome.
func (s *Service) finalizeStandingFire(ctx context.Context, fire ClaimedScheduleFire) error {
	run, err := s.loadTerminalAttempt(ctx, fire.Claim.OrgSlug, fire.Claim.ProjectSlug, fire.Claim.EnvironmentSlug, fire.FireSlug.String(), true)
	if err != nil {
		return err
	}
	var runErr error
	if run.Metadata.Status == "canceled" {
		runErr = authorization.ErrQueuedAuthorityLost
	}
	return s.completeStandingFire(ctx, fire, run, runErr)
}

func (s *Service) completeStandingFire(ctx context.Context, fire ClaimedScheduleFire, run *pipelinesvc.PipelineRunDetail, runErr error) error {
	var candidate notificationsvc.CreateCandidateParams
	var notify bool
	err := s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		if err := s.completeExecutedFireTx(ctx, tx, fire, run, runErr); err != nil {
			return err
		}
		input, failed := retryDecisionInputForFailedRun(fire, run)
		if !failed || xerror.Is(runErr, authorization.ErrQueuedAuthorityLost) ||
			(run.Timeline.Failure != nil && run.Timeline.Failure.OutcomeUncertain) {
			return nil
		}
		// A retained failure must close its logical run even before standing retries are supported.
		input.RefusalReason = "standing_schedule_retry_unavailable"
		var err error
		candidate, notify, err = s.recordRetryDecisionInTx(ctx, tx, input)
		return err
	})
	if err != nil {
		return err
	}
	s.createRetryDecisionNotification(ctx, candidate, notify)
	return nil
}

func (s *Service) finalizeStandingRetry(ctx context.Context, attempt TriggerRetryAttempt) error {
	run, err := s.loadTerminalAttempt(ctx, attempt.OrgSlug, attempt.ProjectSlug, attempt.EnvironmentSlug, attempt.RunSlug.String(), false)
	if err != nil {
		return err
	}
	return s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		if run.Metadata.Status == "canceled" {
			return s.finishRefusedStandingRetry(ctx, tx, attempt, authorization.ErrQueuedAuthorityLost.Message())
		}
		return s.completeRetryAttemptTx(ctx, tx, attempt, run, nil)
	})
}

func (s *Service) finishRefusedStandingRetry(ctx context.Context, tx postgres.DBTX, attempt TriggerRetryAttempt, summary string) error {
	if err := s.repo.ExcludeRefusedStandingRetryObligations(ctx, tx, attempt.OrgSlug, attempt.ProjectSlug, attempt.EnvironmentSlug, attempt.AttemptSlug); err != nil {
		return err
	}
	return s.repo.CompleteTriggerRetryAttempt(ctx, tx, attempt.OrgSlug, attempt.ProjectSlug, attempt.EnvironmentSlug, attempt.AttemptSlug,
		model.PipelineTriggerRetryAttemptStatusFailed, nil, &summary)
}

func standingRefusal(err error) (*xerror.Error, error) {
	if xerror.Is(err, authorization.ErrQueuedAuthorityLost) {
		return authorization.ErrQueuedAuthorityLost, nil
	}
	return errStandingScheduleUnavailable, err
}
