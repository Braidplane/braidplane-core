package notificationsvc

import (
	"context"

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
		candidate.NotificationType != model.NotificationTypePipelineContractFailure ||
		candidate.SourceEntityType != model.EventEntityTypePipeline || candidate.SourceAction != model.EventActionValidate ||
		candidate.SourceRefs["validation_result_slug"] == "" || candidate.SourceRefs["pipeline_slug"] == "" ||
		candidate.SourceRefs["project_slug"] != candidate.ProjectSlug.String() ||
		candidate.SourceRefs["environment_slug"] != candidate.EnvironmentSlug.String() ||
		candidate.SourceRefs["run_slug"] != "" {
		return authorization.Input{}, nil, authorization.ErrQueuedDelegationDenied
	}
	pipeline := slug.Slug(candidate.SourceRefs["pipeline_slug"])
	input := authorization.QueuedActorInput(authorization.Input{
		Operation: authorization.OperationPublishValidationNotification, OrgSlug: &args.OrganizationSlug,
		Action: model.Update, Resource: model.ResourcePipelines,
		Target: model.AuthorizationTarget{
			Kind: "deployment_targets", ProjectSlug: *candidate.ProjectSlug, EnvironmentSlug: *candidate.EnvironmentSlug, Slug: pipeline,
		},
	}, *args.DelegatedActor)
	reads := []authorization.Input{
		{
			Action: model.Read, Resource: model.ResourcePipelines,
			Target: model.AuthorizationTarget{Kind: "pipelines", ProjectSlug: *candidate.ProjectSlug, Slug: pipeline},
		},
		{
			Action: model.Read, Resource: model.ResourceEnvironments,
			Target: model.AuthorizationTarget{Kind: "project_environments", ProjectSlug: *candidate.ProjectSlug, EnvironmentSlug: *candidate.EnvironmentSlug},
		},
		{Action: model.Read, Resource: model.ResourceDataSources},
	}
	return input, reads, nil
}

// ProcessQueuedCandidate rechecks a validation alert's origin before creating its in-app record.
func (s *service) ProcessQueuedCandidate(ctx context.Context, jobID int64, args jobs.NotificationCandidateArgs) error {
	var input authorization.Input
	var additional []authorization.Input
	if args.Delegated != (args.DelegatedActor != nil) {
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
				result, err := pipelinevalidations.New().FindBySlug(ctx, db, args.OrganizationSlug,
					*candidate.ProjectSlug, *candidate.EnvironmentSlug, slug.Slug(candidate.SourceRefs["validation_result_slug"]))
				if xerror.Is(err, pipelinevalidations.ErrResultNotFound) || (err == nil &&
					(result.PipelineSlug.String() != candidate.SourceRefs["pipeline_slug"] || result.Source != "revalidate" ||
						result.Valid || !result.CreatedAt.Equal(candidate.ObservedAt))) {
					return authorization.ErrQueuedAuthorityLost
				}
				return err
			}); err != nil {
				return err
			}
		}
		_, err := s.createCandidateWithDelivery(ctx, args.Candidate, !args.Delegated)
		return err
	}, additional...)
}
