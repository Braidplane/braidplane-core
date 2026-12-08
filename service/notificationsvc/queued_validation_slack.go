package notificationsvc

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/executiondelivery"
	"github.com/Braidplane/braidplane-core/pkg/queue"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	reponotifications "github.com/Braidplane/braidplane-core/postgres/notifications"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

func validationExternalAuthority(params NotificationDeliveryJobParams, source jobs.ValidationAlertDelivery, operation string) (authorization.Input, []authorization.Input) {
	input, reads := validationNotificationAuthority(params.OrgSlug, source.ProjectSlug, source.EnvironmentSlug,
		source.PipelineSlug, source.Actor, operation)
	reads = append(reads,
		authorization.Input{Action: model.Read, Resource: model.ResourceAlertPolicies, Target: model.AuthorizationTarget{Kind: "alert_policies", Slug: params.AlertPolicySlug}},
		authorization.Input{Action: model.Read, Resource: model.ResourceAlertDestinations, Target: model.AuthorizationTarget{Kind: "alert_destinations", Slug: params.DestinationSlug}},
	)
	return input, reads
}

func validationObservationDigest(refs, metadata json.RawMessage) string {
	sum := sha256.New()
	sum.Write(refs)
	sum.Write([]byte{0})
	sum.Write(metadata)
	return hex.EncodeToString(sum.Sum(nil))
}

type delegatedValidationEmailProducer interface {
	EnqueueDelegatedValidationEmail(context.Context, postgres.DBTX, jobs.EmailSendArgs) (queue.QueuedJob, error)
}

func (s *service) enqueueValidationDeliveries(ctx context.Context, tx postgres.DBTX, parent jobs.NotificationCandidateArgs, record slug.Slug) error {
	_, slackAvailable := s.connectionProviders[model.AlertDestinationTypeSlack].(pinnedConnectionProvider)
	email, emailAvailable := s.emailProducer.(delegatedValidationEmailProducer)
	if (!parent.AllowSlack || !slackAvailable) && (!parent.AllowEmail || !emailAvailable) {
		return nil
	}
	targets, err := s.repo.ListDeliveryTargetsForRecord(ctx, tx, parent.OrganizationSlug, record)
	if err != nil {
		return err
	}
	for _, target := range targets {
		var operation string
		switch {
		case target.DestinationType == model.AlertDestinationTypeSlack && parent.AllowSlack && slackAvailable:
			operation = authorization.OperationDeliverValidationSlackNotification
		case target.DestinationType == model.AlertDestinationTypeEmail && parent.AllowEmail && emailAvailable:
			operation = authorization.OperationDeliverValidationEmailNotification
		default:
			continue
		}
		candidate := parent.Candidate
		params := NotificationDeliveryJobParams{
			OrgSlug: parent.OrganizationSlug, RecordSlug: record, DestinationSlug: target.DestinationSlug, AlertPolicySlug: target.AlertPolicySlug,
		}
		source := jobs.ValidationAlertDelivery{
			Actor: *parent.DelegatedActor, ProjectSlug: *candidate.ProjectSlug, EnvironmentSlug: *candidate.EnvironmentSlug,
			PipelineSlug: slug.Slug(candidate.SourceRefs["pipeline_slug"]), ValidationSlug: slug.Slug(candidate.SourceRefs["validation_result_slug"]),
			ObservedAt: candidate.ObservedAt, ObservationDigest: validationObservationDigest(target.SourceRefs, target.SafeMetadata),
		}
		input, reads := validationExternalAuthority(params, source, operation)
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
		source.DestinationDigest, err = alertTestDestinationHash(destination)
		if err != nil {
			return err
		}
		source.PolicyRevision = policy.UpdatedAt.UnixNano()

		var queued queue.QueuedJob
		if target.DestinationType == model.AlertDestinationTypeSlack {
			credential, err := slackTestCredential(ctx, tx, destination)
			if xerror.Is(err, authorization.ErrQueuedAuthorityLost) {
				continue
			}
			if err != nil {
				return err
			}
			params.ValidationSlack = &jobs.ValidationSlackDelivery{
				ValidationAlertDelivery: source, CredentialRevision: credentialssvc.AuditCredentialVersion(credential.Slug, credential.UpdatedAt),
			}
			queued, err = s.deliveryProducer.EnqueueNotificationDelivery(ctx, tx, params)
			if err != nil {
				return err
			}
			if err := authority.Bind(ctx, queued.ID, params.JobArgs()); err != nil {
				return err
			}
		} else {
			queued, err = s.enqueueValidationEmailRecipients(ctx, tx, email, params, source, destination, authority)
			if err != nil {
				return err
			}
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
		params := NotificationDeliveryJobParams{
			OrgSlug: args.OrganizationSlug, RecordSlug: args.RecordSlug, DestinationSlug: args.DestinationSlug, AlertPolicySlug: args.AlertPolicySlug,
		}
		input, reads := validationExternalAuthority(params, source.ValidationAlertDelivery, authorization.OperationDeliverValidationSlackNotification)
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
	params := NotificationDeliveryJobParams{
		OrgSlug: args.OrganizationSlug, RecordSlug: args.RecordSlug, DestinationSlug: args.DestinationSlug, AlertPolicySlug: args.AlertPolicySlug,
	}
	work, destination, err := s.loadValidationDestination(ctx, tx, params, source.ValidationAlertDelivery, model.AlertDestinationTypeSlack)
	if err != nil {
		return validationSlackWork{}, err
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

func (s *service) loadValidationDestination(ctx context.Context, tx postgres.DBTX, params NotificationDeliveryJobParams,
	source jobs.ValidationAlertDelivery, kind model.AlertDestinationType,
) (*reponotifications.DeliveryWork, *reponotifications.AlertDestination, error) {
	if err := checkRetainedValidation(ctx, tx, params.OrgSlug, source.ProjectSlug, source.EnvironmentSlug,
		source.PipelineSlug, source.ValidationSlug, source.ObservedAt); err != nil {
		return nil, nil, err
	}
	work, err := s.repo.FindDeliveryWork(ctx, tx, reponotifications.FindDeliveryWorkParams{
		OrgSlug: params.OrgSlug, RecordSlug: params.RecordSlug, DestinationSlug: params.DestinationSlug, AlertPolicySlug: params.AlertPolicySlug,
	})
	if xerror.Is(err, reponotifications.ErrDeliveryNotFound) {
		return nil, nil, authorization.ErrQueuedAuthorityLost
	}
	if err != nil {
		return nil, nil, err
	}
	if work.DestinationType != kind || work.NotificationType != model.NotificationTypePipelineContractFailure ||
		work.SourceEntityType != model.EventEntityTypePipeline || work.SourceAction != model.EventActionValidate ||
		validationObservationDigest(work.SourceRefs, work.SafeMetadata) != source.ObservationDigest {
		return nil, nil, authorization.ErrQueuedAuthorityLost
	}
	refs, err := decodeStringMap(work.SourceRefs, "validation notification source")
	if err != nil {
		return nil, nil, err
	}
	if refs["project_slug"] != source.ProjectSlug.String() || refs["environment_slug"] != source.EnvironmentSlug.String() ||
		refs["pipeline_slug"] != source.PipelineSlug.String() || refs["validation_result_slug"] != source.ValidationSlug.String() {
		return nil, nil, authorization.ErrQueuedAuthorityLost
	}
	destination, err := s.repo.FindAlertDestinationBySlug(ctx, tx, params.OrgSlug, params.DestinationSlug)
	if xerror.Is(err, ErrDestinationNotFound) {
		return nil, nil, authorization.ErrQueuedAuthorityLost
	}
	if err != nil {
		return nil, nil, err
	}
	policy, err := s.repo.FindAlertPolicyBySlug(ctx, tx, params.OrgSlug, params.AlertPolicySlug)
	if xerror.Is(err, ErrAlertPolicyNotFound) {
		return nil, nil, authorization.ErrQueuedAuthorityLost
	}
	if err != nil {
		return nil, nil, err
	}
	destinationDigest, err := alertTestDestinationHash(destination)
	if err != nil {
		return nil, nil, err
	}
	if !destination.Enabled || !policy.Enabled || !slices.Contains(policy.DestinationSlugs, params.DestinationSlug) ||
		destinationDigest != source.DestinationDigest || policy.UpdatedAt.UnixNano() != source.PolicyRevision {
		return nil, nil, authorization.ErrQueuedAuthorityLost
	}
	return work, destination, nil
}
