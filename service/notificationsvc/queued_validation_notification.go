package notificationsvc

import (
	"context"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/pipelinevalidations"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

// ValidationCandidateAuthorization binds a safe validation observation to its original scoped pipeline.
func ValidationCandidateAuthorization(args jobs.NotificationCandidateArgs) (authorization.Input, []authorization.Input, error) {
	candidate := args.Candidate
	if !args.Delegated || args.DelegatedActor == nil || candidate.ProjectSlug == nil || *candidate.ProjectSlug == "" ||
		candidate.EnvironmentSlug == nil || *candidate.EnvironmentSlug == "" ||
		candidate.OrgSlug == "" || candidate.OrgSlug != args.OrganizationSlug ||
		candidate.RecordSlug == nil || *candidate.RecordSlug == "" || *candidate.RecordSlug != args.ObservationSlug ||
		candidate.DedupeFingerprint != args.ObservationSlug.String() ||
		candidate.NotificationType != model.NotificationTypePipelineContractFailure ||
		candidate.SourceEntityType != model.EventEntityTypePipeline || candidate.SourceAction != model.EventActionValidate ||
		candidate.SourceRefs["validation_result_slug"] == "" || candidate.SourceRefs["pipeline_slug"] == "" ||
		candidate.SourceRefs["project_slug"] != candidate.ProjectSlug.String() ||
		candidate.SourceRefs["environment_slug"] != candidate.EnvironmentSlug.String() ||
		candidate.SourceRefs["run_slug"] != "" {
		return authorization.Input{}, nil, authorization.ErrQueuedDelegationDenied
	}
	input, reads := validationNotificationAuthority(args.OrganizationSlug, *candidate.ProjectSlug, *candidate.EnvironmentSlug,
		slug.Slug(candidate.SourceRefs["pipeline_slug"]), *args.DelegatedActor, authorization.OperationPublishValidationNotification)
	return input, reads, nil
}

func validationNotificationAuthority(org, project, environment, pipeline slug.Slug, actor model.EventActor, operation string) (authorization.Input, []authorization.Input) {
	input := authorization.QueuedActorInput(authorization.Input{
		Operation: operation, OrgSlug: &org, Action: model.Update, Resource: model.ResourcePipelines,
		Target: model.AuthorizationTarget{
			Kind: "deployment_targets", ProjectSlug: project, EnvironmentSlug: environment, Slug: pipeline,
		},
	}, actor)
	reads := []authorization.Input{
		{
			Action: model.Read, Resource: model.ResourcePipelines,
			Target: model.AuthorizationTarget{Kind: "pipelines", ProjectSlug: project, Slug: pipeline},
		},
		{
			Action: model.Read, Resource: model.ResourceEnvironments,
			Target: model.AuthorizationTarget{Kind: "project_environments", ProjectSlug: project, EnvironmentSlug: environment},
		},
		{Action: model.Read, Resource: model.ResourceDataSources},
	}
	return input, reads
}

// ProcessQueuedCandidate rechecks a validation alert's origin before creating its in-app record.
func (s *service) ProcessQueuedCandidate(ctx context.Context, jobID int64, args jobs.NotificationCandidateArgs) error {
	var input authorization.Input
	var additional []authorization.Input
	if args.Delegated != (args.DelegatedActor != nil) || ((args.AllowSlack || args.AllowEmail) && !args.Delegated) {
		return authorization.ErrQueuedDelegationDenied
	}
	if args.Delegated {
		primary, reads, err := ValidationCandidateAuthorization(args)
		if err != nil {
			return err
		}
		input = primary
		additional = reads
	}
	return authorization.RunQueuedOperation(ctx, s.txm, jobID, args.Delegated, input, args, func(ctx context.Context) error {
		if args.Delegated {
			candidate := args.Candidate
			if err := s.txm.RunInTx(ctx, func(ctx context.Context, db postgres.DBTX) error {
				if err := authorization.LockQueuedPublicationOrigin(ctx, db, jobID); err != nil {
					return err
				}
				return checkRetainedValidation(ctx, db, args.OrganizationSlug, *candidate.ProjectSlug, *candidate.EnvironmentSlug,
					slug.Slug(candidate.SourceRefs["pipeline_slug"]), slug.Slug(candidate.SourceRefs["validation_result_slug"]), candidate.ObservedAt)
			}); err != nil {
				return err
			}
		}
		result, err := s.createCandidateWithDelivery(ctx, args.Candidate, !args.Delegated)
		if err != nil || !args.Delegated || (!args.AllowSlack && !args.AllowEmail) || result == nil || !result.created {
			return err
		}
		return s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
			return s.enqueueValidationDeliveries(ctx, tx, args, result.Record.Slug)
		})
	}, additional...)
}

func checkRetainedValidation(ctx context.Context, db postgres.DBTX, org, project, environment, pipeline, validation slug.Slug, observedAt time.Time) error {
	result, err := pipelinevalidations.New().FindBySlug(ctx, db, org, project, environment, validation)
	if xerror.Is(err, pipelinevalidations.ErrResultNotFound) || (err == nil &&
		(result.PipelineSlug != pipeline || result.Source != "revalidate" || result.Valid || !result.CreatedAt.Equal(observedAt))) {
		return authorization.ErrQueuedAuthorityLost
	}
	return err
}
