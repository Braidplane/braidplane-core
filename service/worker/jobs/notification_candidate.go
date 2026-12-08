package jobs

import (
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

// NotificationCandidateArgs carries only validated declaration identities and
// safe diagnostics. Rendered messages, credentials and provider data stay out.
type NotificationCandidateArgs struct {
	Delegated        bool                        `json:"delegated,omitempty"`
	AllowSlack       bool                        `json:"allow_slack,omitempty"`
	AllowEmail       bool                        `json:"allow_email,omitempty"`
	OrganizationSlug slug.Slug                   `json:"organization_slug" river:"unique"`
	ObservationSlug  slug.Slug                   `json:"observation_slug" river:"unique"`
	Candidate        model.NotificationCandidate `json:"candidate"`
	DelegatedActor   *model.EventActor           `json:"delegated_actor,omitempty"`
}

func (NotificationCandidateArgs) Kind() string { return "notification_candidate" }

func (NotificationCandidateArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: NotificationDeliveryQueue, UniqueOpts: river.UniqueOpts{
		ByArgs: true, ByState: rivertype.UniqueOptsByStateDefault(),
	}}
}

// DelegatedNotificationCandidateQueue is separate so older workers cannot consume delegated observations.
const DelegatedNotificationCandidateQueue = "notification_candidate_delegated"

// DelegatedNotificationCandidateArgs uses a distinct River kind during mixed-version upgrades.
type DelegatedNotificationCandidateArgs NotificationCandidateArgs

func (DelegatedNotificationCandidateArgs) Kind() string { return "notification_candidate_delegated" }

func (a DelegatedNotificationCandidateArgs) InsertOpts() river.InsertOpts {
	opts := NotificationCandidateArgs(a).InsertOpts()
	opts.Queue = DelegatedNotificationCandidateQueue
	return opts
}

// SlackNotificationCandidateQueue isolates Slack-enabled candidates from workers
// that cannot verify the additional field in the retained payload.
const SlackNotificationCandidateQueue = "notification_candidate_slack_delegated"

type SlackNotificationCandidateArgs NotificationCandidateArgs

func (SlackNotificationCandidateArgs) Kind() string { return SlackNotificationCandidateQueue }

func (a SlackNotificationCandidateArgs) InsertOpts() river.InsertOpts {
	opts := NotificationCandidateArgs(a).InsertOpts()
	opts.Queue = SlackNotificationCandidateQueue
	return opts
}

// EmailNotificationCandidateQueue isolates candidates whose digest includes email consent.
const EmailNotificationCandidateQueue = "notification_candidate_email_delegated"

type EmailNotificationCandidateArgs NotificationCandidateArgs

func (EmailNotificationCandidateArgs) Kind() string { return EmailNotificationCandidateQueue }

func (a EmailNotificationCandidateArgs) InsertOpts() river.InsertOpts {
	opts := NotificationCandidateArgs(a).InsertOpts()
	opts.Queue = EmailNotificationCandidateQueue
	return opts
}
