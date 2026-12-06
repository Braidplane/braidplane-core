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

func standingRetryTarget(attempt TriggerRetryAttempt) authorization.StandingTriggerTarget {
	return authorization.StandingTriggerTarget{
		Org: attempt.OrgSlug, Project: attempt.ProjectSlug, Environment: attempt.EnvironmentSlug,
		Trigger: attempt.TriggerSlug, Revision: attempt.TriggerRevision, Pipeline: attempt.PipelineSlug,
	}
}

func (s *Service) executeStandingRetry(ctx context.Context, attempt TriggerRetryAttempt, workerJobID int64) error {
	target := standingRetryTarget(attempt)
	var principal authorization.DelegatedPrincipal
	err := s.txm.RunInTx(postgres.WithConsistentSnapshot(ctx), func(ctx context.Context, tx postgres.DBTX) error {
		var capture authorization.StandingScheduleDeployment
		var err error
		principal, capture, err = authorization.CheckStandingScheduleRetry(ctx, tx, target, attempt.AttemptSlug, attempt.RunSlug, workerJobID)
		if err != nil && !xerror.Is(err, authorization.ErrQueuedAuthorityLost) {
			return err
		}
		if xerror.Is(err, authorization.ErrQueuedAuthorityLost) || capture.VersionHash != attempt.PipelineVersionSpecHash {
			principal = authorization.DelegatedPrincipal{}
			if err := s.repo.MarkTriggerRetryAttemptRunning(ctx, tx, target.Org, target.Project, target.Environment, attempt.AttemptSlug); err != nil {
				return err
			}
			return s.cancelStandingRetry(ctx, tx, attempt, workerJobID, authorization.ErrQueuedAuthorityLost)
		}
		return s.markTriggerRetryRunning(ctx, tx, attempt, s.clock.Now().UTC())
	})
	if xerror.Is(err, pipelinetriggers.ErrPipelineTriggerNotFound) {
		return nil
	}
	if err != nil || principal.PrincipalID == "" {
		return err
	}

	actor := principal.EventActor()
	runCtx := authorization.WithStandingScheduleRetryPublication(ctx, target, attempt.AttemptSlug, attempt.RunSlug, workerJobID, actor)
	run, runErr := s.executeRetryAttempt(runCtx, attempt, actor)
	if xerror.Is(runErr, authorization.ErrQueuedDelegationDenied) {
		return runErr
	}
	if run == nil && xerror.Is(runErr, authorization.ErrQueuedAuthorityLost) {
		return s.txm.RunInTx(postgres.WithConsistentSnapshot(ctx), func(ctx context.Context, tx postgres.DBTX) error {
			_, _, err := authorization.CheckStandingScheduleRetry(ctx, tx, target, attempt.AttemptSlug, attempt.RunSlug, workerJobID)
			if err != nil && !xerror.Is(err, authorization.ErrQueuedAuthorityLost) {
				return err
			}
			return s.cancelStandingRetry(ctx, tx, attempt, workerJobID, runErr)
		})
	}
	if run != nil {
		return s.completeStandingRetry(ctx, attempt, run, runErr)
	}
	if runErr == nil {
		return xerror.Unexpected().Detail("standing schedule retry completed without a run")
	}
	if xerror.Is(runErr, pipelinesvc.ErrExecutionPaused) || xerror.Is(runErr, pipelinesvc.ErrExecutionControlRevision) {
		var requeued bool
		err := s.txm.RunInTx(postgres.WithConsistentSnapshot(ctx), func(ctx context.Context, tx postgres.DBTX) error {
			_, _, err := authorization.CheckStandingScheduleRetry(ctx, tx, target, attempt.AttemptSlug, attempt.RunSlug, workerJobID)
			if xerror.Is(err, authorization.ErrQueuedAuthorityLost) {
				return s.cancelStandingRetry(ctx, tx, attempt, workerJobID, authorization.ErrQueuedAuthorityLost)
			}
			if err != nil {
				return err
			}
			if err := authorization.RequeueStandingScheduleRetry(ctx, tx, attempt.AttemptSlug, attempt.RunSlug, workerJobID); err != nil {
				return err
			}
			requeued = true
			return nil
		})
		if err != nil || !requeued {
			return err
		}
		return runErr
	}
	retained, err := s.executor.GetRun(ctx, target.Org, target.Project, target.Environment, attempt.RunSlug.String())
	if err != nil && !xerror.Is(err, pipelinesvc.ErrPipelineRunNotFound) {
		return xerror.Join(runErr, err)
	}
	// An admitted attempt belongs to the fenced finalizer, even after an uncertain worker result.
	if retained != nil && (retained.Timeline.Revision > 0 || retained.Metadata.Status == "succeeded" ||
		retained.Metadata.Status == "failed" || retained.Metadata.Status == "canceled") {
		return runErr
	}
	return s.txm.RunInTx(postgres.WithConsistentSnapshot(ctx), func(ctx context.Context, tx postgres.DBTX) error {
		_, _, err := authorization.CheckStandingScheduleRetry(ctx, tx, target, attempt.AttemptSlug, attempt.RunSlug, workerJobID)
		if xerror.Is(err, authorization.ErrQueuedAuthorityLost) {
			return s.cancelStandingRetry(ctx, tx, attempt, workerJobID, authorization.ErrQueuedAuthorityLost)
		}
		if err != nil {
			return err
		}
		status := model.PipelineTriggerRetryAttemptStatusSkipped
		if xerror.Is(runErr, pipelinesvc.ErrRetryElapsed) {
			status = model.PipelineTriggerRetryAttemptStatusExhausted
		}
		// The preceding run remains the last admitted attempt when this retry never starts.
		if err := s.repo.CompleteTriggerRetryAttempt(ctx, tx, target.Org, target.Project, target.Environment, attempt.AttemptSlug, status, nil, nil); err != nil {
			return err
		}
		return s.executor.FailUnadmittedRun(ctx, target.Org, target.Project, target.Environment, attempt.RunSlug)
	})
}

func (s *Service) cancelStandingRetry(ctx context.Context, tx postgres.DBTX, attempt TriggerRetryAttempt, workerJobID int64, cause error) error {
	if err := s.executor.CancelRefusedScheduleRun(ctx, attempt.OrgSlug, attempt.ProjectSlug, attempt.EnvironmentSlug, attempt.RunSlug, workerJobID, cause); err != nil {
		return err
	}
	return s.finishRefusedStandingRetry(ctx, tx, attempt, authorization.ErrQueuedAuthorityLost.Message())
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
	err := s.txm.RunInTx(postgres.WithConsistentSnapshot(ctx), func(ctx context.Context, tx postgres.DBTX) error {
		if err := s.completeExecutedFireTx(ctx, tx, fire, run, runErr); err != nil {
			return err
		}
		input, failed := retryDecisionInputForFailedRun(fire, run)
		if !failed {
			return nil
		}
		var err error
		candidate, notify, err = s.recordStandingRetryDecisionInTx(ctx, tx, standingScheduleTarget(fire.Trigger), input, runErr)
		return err
	})
	if err != nil {
		return err
	}
	s.createRetryDecisionNotification(ctx, candidate, notify)
	return nil
}

func (s *Service) finalizeStandingRetry(ctx context.Context, attempt TriggerRetryAttempt) error {
	run, err := s.loadTerminalAttempt(ctx, attempt.OrgSlug, attempt.ProjectSlug, attempt.EnvironmentSlug, attempt.RunSlug.String(), true)
	if err != nil {
		return err
	}
	return s.completeStandingRetry(ctx, attempt, run, nil)
}

func (s *Service) completeStandingRetry(ctx context.Context, attempt TriggerRetryAttempt, run *pipelinesvc.PipelineRunDetail, runErr error) error {
	var candidate notificationsvc.CreateCandidateParams
	var notify bool
	err := s.txm.RunInTx(postgres.WithConsistentSnapshot(ctx), func(ctx context.Context, tx postgres.DBTX) error {
		if run.Metadata.Status == "canceled" {
			return s.finishRefusedStandingRetry(ctx, tx, attempt, authorization.ErrQueuedAuthorityLost.Message())
		}
		if err := s.completeRetryAttemptTx(ctx, tx, attempt, run, runErr); err != nil {
			return err
		}
		input, failed := retryDecisionInputForRetryAttempt(attempt, run)
		if !failed {
			return nil
		}
		var err error
		candidate, notify, err = s.recordStandingRetryDecisionInTx(ctx, tx, standingRetryTarget(attempt), input, runErr)
		return err
	})
	if err != nil {
		return err
	}
	s.createRetryDecisionNotification(ctx, candidate, notify)
	return nil
}

func (s *Service) recordStandingRetryDecisionInTx(ctx context.Context, tx postgres.DBTX, target authorization.StandingTriggerTarget, input RetryDecisionInput, runErr error) (notificationsvc.CreateCandidateParams, bool, error) {
	if xerror.Is(runErr, authorization.ErrQueuedAuthorityLost) ||
		(input.FailedRun.Timeline.Failure != nil && input.FailedRun.Timeline.Failure.OutcomeUncertain) {
		return notificationsvc.CreateCandidateParams{}, false, nil
	}
	if input.RetryPolicy.Enabled {
		_, err := authorization.CheckStandingTriggerDelegation(ctx, tx, target)
		if xerror.Is(err, authorization.ErrQueuedAuthorityLost) {
			input.RefusalReason = "standing_schedule_authority_lost"
		} else if err != nil {
			return notificationsvc.CreateCandidateParams{}, false, err
		}
	}
	input.ExecutionError = runErr
	return s.recordRetryDecisionInTx(ctx, tx, input)
}

func (s *Service) finishRefusedStandingRetry(ctx context.Context, tx postgres.DBTX, attempt TriggerRetryAttempt, summary string) error {
	if err := s.repo.ExcludeRefusedStandingRetryObligations(ctx, tx, attempt.OrgSlug, attempt.ProjectSlug, attempt.EnvironmentSlug, attempt.AttemptSlug); err != nil {
		return err
	}
	return s.repo.CompleteTriggerRetryAttempt(ctx, tx, attempt.OrgSlug, attempt.ProjectSlug, attempt.EnvironmentSlug, attempt.AttemptSlug,
		model.PipelineTriggerRetryAttemptStatusFailed, nil, &summary)
}
