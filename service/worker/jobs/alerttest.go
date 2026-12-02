package jobs

import (
	"github.com/riverqueue/river"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

const DelegatedAlertTestQueue = "alert_test_delegated"

// AlertTestArgs identifies one recipient without putting addresses or provider configurations in River.
type AlertTestArgs struct {
	Delegated        bool             `json:"delegated"`
	OrganizationSlug slug.Slug        `json:"organization_slug"`
	DestinationSlug  slug.Slug        `json:"destination_slug"`
	DestinationHash  string           `json:"destination_hash"`
	Actor            model.EventActor `json:"actor"`
	RecipientIndex   int              `json:"recipient_index"`
}

func (AlertTestArgs) Kind() string { return "alert_destination_test" }

func (AlertTestArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: DelegatedAlertTestQueue}
}
