package jobs

import (
	"time"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

const NotificationDeliveryQueue = "notification_delivery"

// NotificationDeliveryArgs is the durable River payload for one notification
// dispatch. It intentionally carries only slugs; renderable message data,
// recipients, provider responses, configs, and credentials stay out of River args.
type NotificationDeliveryArgs struct {
	Delegated        bool                     `json:"delegated,omitempty"`
	ValidationSlack  *ValidationSlackDelivery `json:"validation_slack,omitempty"`
	Test             bool                     `json:"test,omitempty"`
	OrganizationSlug slug.Slug                `json:"organization_slug" river:"unique"`
	RecordSlug       slug.Slug                `json:"record_slug" river:"unique"`
	DestinationSlug  slug.Slug                `json:"destination_slug" river:"unique"`
	AlertPolicySlug  slug.Slug                `json:"alert_policy_slug"`
}

// ValidationAlertDelivery pins a delegated validation alert to its original target.
type ValidationAlertDelivery struct {
	Actor             model.EventActor `json:"actor"`
	ProjectSlug       slug.Slug        `json:"project_slug"`
	EnvironmentSlug   slug.Slug        `json:"environment_slug"`
	PipelineSlug      slug.Slug        `json:"pipeline_slug"`
	ValidationSlug    slug.Slug        `json:"validation_slug"`
	ObservedAt        time.Time        `json:"observed_at"`
	DestinationDigest string           `json:"destination_digest"`
	PolicyRevision    int64            `json:"policy_revision"`
	ObservationDigest string           `json:"observation_digest"`
}

// ValidationSlackDelivery also pins the Slack connection credential version.
type ValidationSlackDelivery struct {
	ValidationAlertDelivery
	CredentialRevision string `json:"credential_revision"`
}

// Kind returns the stable River job kind for notification delivery.
func (NotificationDeliveryArgs) Kind() string {
	return "notification_delivery"
}

// InsertOpts routes dispatch jobs to the notification delivery queue and
// deduplicates the safe slug identity while jobs are in default unique states.
func (NotificationDeliveryArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{
		Queue: NotificationDeliveryQueue,
		UniqueOpts: river.UniqueOpts{
			ByArgs:  true,
			ByState: rivertype.UniqueOptsByStateDefault(),
		},
	}
}

// DelegatedNotificationDeliveryQueue prevents older workers from consuming authorized dispatches as native.
const DelegatedNotificationDeliveryQueue = "notification_delivery_delegated"

type DelegatedNotificationDeliveryArgs NotificationDeliveryArgs

func (DelegatedNotificationDeliveryArgs) Kind() string { return "notification_delivery_delegated" }

func (a DelegatedNotificationDeliveryArgs) InsertOpts() river.InsertOpts {
	opts := NotificationDeliveryArgs(a).InsertOpts()
	opts.Queue = DelegatedNotificationDeliveryQueue
	return opts
}
