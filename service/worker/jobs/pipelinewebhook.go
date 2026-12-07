package jobs

import (
	"slices"
	"time"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
)

const (
	StandingWebhookDeliveryQueue      = "pipeline_webhook_standing"
	DelegatedWebhookReplayQueue       = "pipeline_webhook_replay_delegated_v2"
	LegacyDelegatedWebhookReplayQueue = "pipeline_webhook_replay_delegated"
)

// PipelineWebhookDeliveryArgs identifies one encrypted accepted delivery.
type PipelineWebhookDeliveryArgs struct {
	Standing     bool      `json:"standing,omitempty"`
	Delegated    bool      `json:"delegated,omitempty"`
	WorkerJobID  int64     `json:"-"`
	FinalizeOnly bool      `json:"finalize_only,omitempty" river:"unique"`
	ReceiverID   string    `json:"receiver_id" river:"unique"`
	DeliveryID   string    `json:"delivery_id" river:"unique"`
	RunAttempt   int       `json:"run_attempt" river:"unique"`
	Cleanup      bool      `json:"cleanup,omitempty" river:"unique"`
	ScheduledAt  time.Time `json:"scheduled_at"`
}

func (PipelineWebhookDeliveryArgs) Kind() string { return "pipeline_webhook_delivery" }

func (a PipelineWebhookDeliveryArgs) InsertOpts() river.InsertOpts {
	states := rivertype.UniqueOptsByStateDefault()
	if a.Standing && a.FinalizeOnly {
		// A completed finalizer may leave a terminal delivery decision to recover.
		states = slices.DeleteFunc(states, func(state rivertype.JobState) bool { return state == rivertype.JobStateCompleted })
	}
	return river.InsertOpts{
		Queue: PipelineScheduleQueue, ScheduledAt: a.ScheduledAt,
		UniqueOpts: river.UniqueOpts{ByArgs: true, ByState: states},
	}
}
