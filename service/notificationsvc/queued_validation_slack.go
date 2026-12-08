package notificationsvc

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/executiondelivery"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	reponotifications "github.com/Braidplane/braidplane-core/postgres/notifications"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

func validationSlackAuthority(args jobs.NotificationDeliveryArgs) (authorization.Input, []authorization.Input) {
	source := args.ValidationSlack
	input, reads := validationNotificationAuthority(args.OrganizationSlug, source.ProjectSlug, source.EnvironmentSlug,
		source.PipelineSlug, source.Actor, authorization.OperationDeliverValidationSlackNotification)
	reads = append(reads,
		authorization.Input{Action: model.Read, Resource: model.ResourceAlertPolicies, Target: model.AuthorizationTarget{Kind: "alert_policies", Slug: args.AlertPolicySlug}},
		authorization.Input{Action: model.Read, Resource: model.ResourceAlertDestinations, Target: model.AuthorizationTarget{Kind: "alert_destinations", Slug: args.DestinationSlug}},
	)
	return input, reads
}

func validationSlackObservationDigest(refs, metadata json.RawMessage) string {
	sum := sha256.New()
	sum.Write(refs)
	sum.Write([]byte{0})
	sum.Write(metadata)
	return hex.EncodeToString(sum.Sum(nil))
}

func (s *service) enqueueValidationSlackDeliveries(ctx context.Context, tx postgres.DBTX, parent jobs.NotificationCandidateArgs, record slug.Slug) error {
	if _, ok := s.connectionProviders[model.AlertDestinationTypeSlack].(pinnedConnectionProvider); !ok {
		return nil
	}
	targets, err := s.repo.ListDeliveryTargetsForRecord(ctx, tx, parent.OrganizationSlug, record)
	if err != nil {
		return err
	}
	for _, target := range targets {
		if target.DestinationType != model.AlertDestinationTypeSlack {
			continue
		}
		candidate := parent.Candidate
		params := NotificationDeliveryJobParams{
			OrgSlug: parent.OrganizationSlug, RecordSlug: record, DestinationSlug: target.DestinationSlug, AlertPolicySlug: target.AlertPolicySlug,
			ValidationSlack: &jobs.ValidationSlackDelivery{
				Actor: *parent.DelegatedActor, ProjectSlug: *candidate.ProjectSlug, EnvironmentSlug: *candidate.EnvironmentSlug,
				PipelineSlug: slug.Slug(candidate.SourceRefs["pipeline_slug"]), ValidationSlug: slug.Slug(candidate.SourceRefs["validation_result_slug"]),
				ObservedAt: candidate.ObservedAt, ObservationDigest: validationSlackObservationDigest(target.SourceRefs, target.SafeMetadata),
			},
		}
		input, reads := validationSlackAuthority(params.JobArgs())
		authority, err := authorization.PrepareQueuedChildAuthorization(ctx, input, reads...)
		if xerror.Is(err, authorization.ErrQueuedAuthorityLost) {
			continue
		}
		if err != nil {
			return err
		}
		destination, err := s.repo.FindAlertDestinationBySlug(ctx, tx, params.OrgSlug, params.DestinationSlug)
		if err != nil {
			return err
		}
		policy, err := s.repo.FindAlertPolicyBySlug(ctx, tx, params.OrgSlug, params.AlertPolicySlug)
		if err != nil {
			return err
		}
		credential, err := slackTestCredential(ctx, tx, destination)
		if xerror.Is(err, authorization.ErrQueuedAuthorityLost) {
			continue
		}
		if err != nil {
			return err
		}
		params.ValidationSlack.DestinationDigest, err = alertTestDestinationHash(destination)
		if err != nil {
			return err
		}
		params.ValidationSlack.PolicyRevision = policy.UpdatedAt.UnixNano()
		params.ValidationSlack.CredentialRevision = credentialssvc.AuditCredentialVersion(credential.Slug, credential.UpdatedAt)
		queued, err := s.deliveryProducer.EnqueueNotificationDelivery(ctx, tx, params)
		if err != nil {
			return err
		}
		if err := authority.Bind(ctx, queued.ID, params.JobArgs()); err != nil {
			return err
		}
		if _, err := s.repo.UpdateRecordDispatchSummary(ctx, tx, reponotifications.UpdateRecordDispatchSummaryParams{
			OrgSlug: params.OrgSlug, RecordSlug: record, DestinationSlug: params.DestinationSlug,
			Status: model.NotificationDispatchStatusQueued, QueuedAt: s.clk.Now().UTC(),
			JobKind: queued.Kind, JobQueue: queued.Queue, JobState: queued.State,
		}); err != nil {
			return err
		}
	}
	return nil
}

// ProcessQueuedDelivery checks the stored delegation before dispatching a validation alert.
func (s *service) ProcessQueuedDelivery(ctx context.Context, jobID int64, args jobs.NotificationDeliveryArgs) error {
	if !args.Delegated && args.ValidationSlack == nil {
		if err := authorization.RunQueuedOperation(ctx, s.txm, jobID, false, authorization.Input{}, args, func(context.Context) error { return nil }); err != nil {
			return err
		}
		return s.DeliverNotification(ctx, DeliverNotificationParams{
			Test: args.Test, OrgSlug: args.OrganizationSlug, RecordSlug: args.RecordSlug,
			DestinationSlug: args.DestinationSlug, AlertPolicySlug: args.AlertPolicySlug,
		})
	}
	if !args.Delegated || args.ValidationSlack == nil || args.Test || jobID <= 0 ||
		args.RecordSlug == "" || args.AlertPolicySlug == "" || args.DestinationSlug == "" {
		return authorization.ErrQueuedDelegationDenied
	}
	source := args.ValidationSlack
	if source.ProjectSlug == "" || source.EnvironmentSlug == "" || source.PipelineSlug == "" || source.ValidationSlug == "" ||
		source.ObservedAt.IsZero() || source.DestinationDigest == "" || source.CredentialRevision == "" || source.PolicyRevision <= 0 || source.ObservationDigest == "" {
		return authorization.ErrQueuedDelegationDenied
	}
	provider, ok := s.connectionProviders[model.AlertDestinationTypeSlack].(pinnedConnectionProvider)
	if !ok {
		return authorization.ErrQueuedAuthorityLost
	}
	load := func(ctx context.Context) (validationSlackWork, error) {
		var captured validationSlackWork
		input, reads := validationSlackAuthority(args)
		err := authorization.RunQueuedOperation(postgres.WithoutTransaction(ctx), s.txm, jobID, true, input, args,
			func(ctx context.Context) error {
				return s.txm.RunRead(ctx, func(ctx context.Context, tx postgres.DBTX) error {
					var err error
					captured, err = s.loadValidationSlackWork(ctx, tx, args)
					return err
				})
			}, reads...)
		return captured, err
	}
	initial, err := load(ctx)
	if err != nil {
		return err
	}
	return s.dispatchConnectionNotification(ctx, initial.work, func(ctx context.Context, text string, claim reponotifications.ConnectionDeliveryClaim) error {
		ctx = providercall.WithCheck(ctx, func(ctx context.Context) error {
			if claim.LeaseUntil == nil || !s.clk.Now().Before(*claim.LeaseUntil) {
				return authorization.ErrQueuedAuthorityLost
			}
			_, err := load(ctx)
			return err
		})
		err := provider.SendPinned(ctx, args.OrganizationSlug, initial.connection, text, initial.credentialVersion, source.Actor)
		if xerror.Is(err, authorization.ErrQueuedAuthorityLost) || xerror.Is(err, authorization.ErrQueuedDelegationDenied) ||
			xerror.Is(err, credentialssvc.ErrRuntimeCredentialChanged) || xerror.Is(err, credentialssvc.ErrProviderGrantRevoked) ||
			xerror.Is(err, credentialssvc.ErrCredentialNotFound) {
			return &DeliveryError{Category: "authorization_lost", Message: "Delegated Slack delivery was refused before dispatch"}
		}
		if executiondelivery.IsNotExecuted(err) {
			return &DeliveryError{Category: "dependency_unavailable", Message: "A Slack delivery dependency is unavailable", Retryable: true}
		}
		var refused *DeliveryError
		if err == nil || xerror.As(err, &refused) && refused.Category != "provider_unavailable" {
			return err
		}
		return &DeliveryError{Category: "result_unverified", Message: "Slack delivery may have occurred before its result could be verified"}
	})
}

type validationSlackWork struct {
	work              *reponotifications.DeliveryWork
	connection        slug.Slug
	credentialVersion string
}

func (s *service) loadValidationSlackWork(ctx context.Context, tx postgres.DBTX, args jobs.NotificationDeliveryArgs) (validationSlackWork, error) {
	source := args.ValidationSlack
	if err := checkRetainedValidation(ctx, tx, args.OrganizationSlug, source.ProjectSlug, source.EnvironmentSlug,
		source.PipelineSlug, source.ValidationSlug, source.ObservedAt); err != nil {
		return validationSlackWork{}, err
	}
	work, err := s.repo.FindDeliveryWork(ctx, tx, reponotifications.FindDeliveryWorkParams{
		OrgSlug: args.OrganizationSlug, RecordSlug: args.RecordSlug, DestinationSlug: args.DestinationSlug, AlertPolicySlug: args.AlertPolicySlug,
	})
	if xerror.Is(err, reponotifications.ErrDeliveryNotFound) {
		return validationSlackWork{}, authorization.ErrQueuedAuthorityLost
	}
	if err != nil {
		return validationSlackWork{}, err
	}
	if work.DestinationType != model.AlertDestinationTypeSlack || work.NotificationType != model.NotificationTypePipelineContractFailure ||
		work.SourceEntityType != model.EventEntityTypePipeline || work.SourceAction != model.EventActionValidate ||
		validationSlackObservationDigest(work.SourceRefs, work.SafeMetadata) != source.ObservationDigest {
		return validationSlackWork{}, authorization.ErrQueuedAuthorityLost
	}
	refs, err := decodeStringMap(work.SourceRefs, "validation notification source")
	if err != nil {
		return validationSlackWork{}, err
	}
	if refs["project_slug"] != source.ProjectSlug.String() || refs["environment_slug"] != source.EnvironmentSlug.String() ||
		refs["pipeline_slug"] != source.PipelineSlug.String() || refs["validation_result_slug"] != source.ValidationSlug.String() {
		return validationSlackWork{}, authorization.ErrQueuedAuthorityLost
	}
	destination, err := s.repo.FindAlertDestinationBySlug(ctx, tx, args.OrganizationSlug, args.DestinationSlug)
	if xerror.Is(err, ErrDestinationNotFound) {
		return validationSlackWork{}, authorization.ErrQueuedAuthorityLost
	}
	if err != nil {
		return validationSlackWork{}, err
	}
	policy, err := s.repo.FindAlertPolicyBySlug(ctx, tx, args.OrganizationSlug, args.AlertPolicySlug)
	if xerror.Is(err, ErrAlertPolicyNotFound) {
		return validationSlackWork{}, authorization.ErrQueuedAuthorityLost
	}
	if err != nil {
		return validationSlackWork{}, err
	}
	destinationDigest, err := alertTestDestinationHash(destination)
	if err != nil {
		return validationSlackWork{}, err
	}
	if !destination.Enabled || !policy.Enabled || destinationDigest != source.DestinationDigest || policy.UpdatedAt.UnixNano() != source.PolicyRevision {
		return validationSlackWork{}, authorization.ErrQueuedAuthorityLost
	}
	credential, err := slackTestCredential(ctx, tx, destination)
	if err != nil {
		return validationSlackWork{}, err
	}
	if credentialssvc.AuditCredentialVersion(credential.Slug, credential.UpdatedAt) != source.CredentialRevision {
		return validationSlackWork{}, authorization.ErrQueuedAuthorityLost
	}
	connection, err := connectionSlug(destination.NonSecretConfig)
	if err != nil {
		return validationSlackWork{}, err
	}
	return validationSlackWork{work: work, connection: connection, credentialVersion: credentialssvc.RuntimeCredentialVersion(credential.Slug, credential.UpdatedAt)}, nil
}
