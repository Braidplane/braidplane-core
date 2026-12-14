package producer

import (
	"context"
	"crypto/sha256"
	"fmt"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/queue"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/notificationsvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

type notificationCandidateProducer struct{ enqueuer queue.Enqueuer }

func NewNotificationCandidateProducer(enqueuer queue.Enqueuer) (notificationsvc.CandidateProducer, error) {
	if enqueuer == nil {
		return nil, xerror.Unexpected().Detail("queue enqueuer is required")
	}
	return &notificationCandidateProducer{enqueuer: enqueuer}, nil
}

func (p *notificationCandidateProducer) EnqueueCandidate(ctx context.Context, tx postgres.DBTX, candidate notificationsvc.CreateCandidateParams) error {
	if err := notificationsvc.ValidateCandidate(candidate); err != nil {
		return err
	}
	if candidate.RecordSlug == nil {
		identity := sha256.Sum256([]byte(candidate.OrgSlug.String() + "/" + candidate.DedupeFingerprint))
		record := slug.Slug(fmt.Sprintf("notification-%x", identity))
		candidate.RecordSlug = &record
	}
	args := jobs.NotificationCandidateArgs{OrganizationSlug: candidate.OrgSlug, ObservationSlug: *candidate.RecordSlug, Candidate: candidate}
	var input authorization.Input
	var reads []authorization.Input
	if authorization.DelegatedSource(ctx) != "" && candidate.SourceEntityType == model.EventEntityTypePipeline &&
		candidate.SourceAction == model.EventActionValidate {
		actor := reqctx.AttributedActor(ctx, candidate.OrgSlug, authorization.DelegatedActor(ctx))
		args.Delegated, args.DelegatedActor = true, &actor
		args.AllowSlack = authorization.DelegatedOperationInScope(ctx, authorization.OperationDeliverValidationSlackNotification)
		args.AllowEmail = authorization.DelegatedOperationInScope(ctx, authorization.OperationDeliverValidationEmailNotification)
		var err error
		input, reads, err = notificationsvc.ValidationCandidateAuthorization(args)
		if err != nil {
			return err
		}
	}
	if args.DelegatedActor == nil {
		_, err := p.enqueuer.EnqueueTx(ctx, tx, queue.EnqueueRequest{Queue: jobs.NotificationDeliveryQueue, Args: args})
		return err
	}
	var delegated queue.JobArgs = jobs.DelegatedNotificationCandidateArgs(args)
	switch {
	case args.AllowEmail:
		delegated = jobs.EmailNotificationCandidateArgs(args)
	case args.AllowSlack:
		delegated = jobs.SlackNotificationCandidateArgs(args)
	}
	queued, err := p.enqueuer.EnqueueTx(ctx, tx, queue.EnqueueRequest{Queue: delegated.InsertOpts().Queue, Args: delegated})
	if err != nil {
		return err
	}
	return authorization.SaveQueuedDelegation(ctx, tx, queued.ID, input, delegated, reads...)
}
