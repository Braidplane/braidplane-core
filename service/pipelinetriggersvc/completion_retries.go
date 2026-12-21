package pipelinetriggersvc

import (
	"context"
	"encoding/json"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/pipelineruns"
	"github.com/Braidplane/braidplane-core/postgres/pipelinetriggers"
	"github.com/Braidplane/braidplane-core/service/admissionsvc"
	"github.com/Braidplane/braidplane-core/service/pipelineschedulesvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

func (s *CompletionDispatcher) finalizeAttempt(ctx context.Context, ref pipelinetriggers.CompletionDispatchRef) error {
	return s.txm.RunInTx(postgres.WithConsistentSnapshot(ctx), func(ctx context.Context, db postgres.DBTX) error {
		snapshot, authorityErr := s.checker.CheckCompletionSnapshot(ctx, ref.OrgSlug, ref.ProjectSlug, ref.EnvironmentSlug, ref.ID)
		if snapshot != nil && snapshot.State != "accepted" {
			return nil
		}
		if authorityErr != nil {
			var typed *xerror.Error
			if snapshot == nil || !xerror.As(authorityErr, &typed) || typed.Kind() != xerror.KindInvalidInput {
				return authorityErr
			}
		}
		evaluatedAt, err := s.repo.FenceCompletionRetryDecision(ctx, db, ref.OrgSlug, ref.ID)
		if err != nil {
			return err
		}
		// A candidate listed before this transaction may already have a committed retry decision.
		decisions, err := s.repo.ListTriggerRetryAttemptsForRun(ctx, db, ref.OrgSlug, ref.ProjectSlug, ref.EnvironmentSlug, ref.FailedRunSlug)
		if err != nil {
			return err
		}
		for _, decision := range decisions {
			if decision.RetryOfRunSlug == ref.FailedRunSlug {
				return nil
			}
		}
		failed, err := s.executor.GetRun(ctx, ref.OrgSlug, ref.ProjectSlug, ref.EnvironmentSlug, ref.FailedRunSlug.String())
		if err != nil {
			return err
		}
		if failed.Metadata.Status != "failed" || failed.Metadata.Source.RootRunSlug != snapshot.ChildRunSlug ||
			failed.Metadata.PipelineVersionSpecHash != snapshot.VersionHash || failed.Metadata.PipelineSlug != snapshot.PipelineSlug.String() {
			return xerror.Unexpected().Detail("completion finalization does not match its failed attempt")
		}
		root := failed
		if failed.Metadata.Source.AttemptNumber > 1 {
			root, err = s.executor.GetRun(ctx, ref.OrgSlug, ref.ProjectSlug, ref.EnvironmentSlug, snapshot.ChildRunSlug.String())
			if err != nil {
				return err
			}
		}
		baseAt := failed.Metadata.StartedAt
		if evaluatedAt.After(baseAt) {
			baseAt = evaluatedAt
		}
		var refusalReason string
		if authorityErr != nil {
			refusalReason = snapshot.DecisionReason
		} else if binding := snapshot.ArtifactHandoff; binding != nil {
			failure := failed.Timeline.Failure
			if !baseAt.Before(snapshot.ArtifactExpiresAt) {
				refusalReason = "artifact_expired"
			} else if failure == nil || failure.Step != binding.DownstreamQueryStepSlug ||
				failure.ReasonCode != pipelinerun.FailureReasonCodeArtifactReadTransient || failure.AutomaticRetryProhibited {
				refusalReason = "artifact_failure_not_retryable"
			}
		}
		record, enqueue, err := pipelineschedulesvc.BuildRetryAttempt(pipelineschedulesvc.RetryDecisionInput{
			OrgSlug: ref.OrgSlug, ProjectSlug: ref.ProjectSlug, EnvironmentSlug: ref.EnvironmentSlug,
			TriggerSlug: snapshot.TriggerSlug, TriggerRevision: snapshot.TriggerRevision, PipelineSlug: snapshot.PipelineSlug,
			VersionPolicy:           model.PipelineTriggerVersionPolicy{Mode: model.PipelineTriggerVersionPolicyModePinned, PinnedVersionHash: &snapshot.VersionHash},
			PipelineVersionSpecHash: snapshot.VersionHash, RuntimeInputKeys: []string{}, RetryPolicy: snapshot.RetryPolicy,
			FailedRun: failed, RefusalReason: refusalReason, BaseAt: baseAt, ElapsedBaseAt: root.Metadata.StartedAt, RetryRandom: s.retryRandom,
		})
		if err != nil {
			return err
		}
		if enqueue && snapshot.ArtifactHandoff != nil && !record.ScheduledAt.Before(snapshot.ArtifactExpiresAt) {
			record.Status = model.PipelineTriggerRetryAttemptStatusSkipped
			record.DecisionReason = "artifact_expired"
			enqueue = false
		}
		if !enqueue {
			_, err := s.repo.RecordTriggerRetryAttempt(ctx, db, record)
			return err
		}
		var args jobs.PipelineRunExecutionArgs
		err = postgres.RunInSavepoint(ctx, db, func(ctx context.Context, _ postgres.DBTX) error {
			var err error
			args, err = s.executor.AcceptCompletionRetryRun(ctx, ref.OrgSlug, ref.ProjectSlug, ref.EnvironmentSlug, snapshot, record.RunSlug, record.Source, record.ScheduledAt)
			return err
		})
		if pipelineruns.IsRunSlugConflict(err) {
			record.Status = model.PipelineTriggerRetryAttemptStatusSkipped
			record.DecisionReason = "run_slug_reserved"
			_, err := s.repo.RecordTriggerRetryAttempt(ctx, db, record)
			return err
		}
		if xerror.Is(err, admissionsvc.ErrAdmissionDenied) {
			return s.repo.DeferCompletionRunFinalization(ctx, db, ref.OrgSlug, ref.ID, ref.FailedRunSlug, "capacity_waiting")
		}
		if err != nil {
			return err
		}
		if _, err := s.repo.RecordTriggerRetryAttempt(ctx, db, record); err != nil {
			return err
		}
		raw, err := json.Marshal(args)
		if err != nil {
			return xerror.Unexpected().With(err)
		}
		return s.repo.SaveCompletionRetryExecution(ctx, db, ref.OrgSlug, ref.ID, record.RunSlug, raw)
	})
}
