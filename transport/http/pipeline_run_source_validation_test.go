package http

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
)

func TestPipelineRunSourceRejectsMismatchedEntrypoint(t *testing.T) {
	for _, kind := range []model.PipelineRunSourceType{
		model.PipelineRunSourceTypeManual, model.PipelineRunSourceTypeAPI,
		model.PipelineRunSourceTypeCompletion,
	} {
		t.Run(kind.String(), func(t *testing.T) {
			source := pipelinerun.RunSourceSummary{Type: kind, ActorType: model.EventActorTypeSystem, Summary: "Run", Entrypoint: model.PipelineRunSourceEntrypointAPI}
			if kind == model.PipelineRunSourceTypeAPI {
				source.Entrypoint = model.PipelineRunSourceEntrypointUI
			}
			require.Nil(t, toAPIPipelineRunSourceSummary(source), "mismatched entrypoint must not be published")
		})
	}
}

func TestPipelineRunSourceRequiresVerifiedWebhookDelivery(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	source := pipelinerun.RunSourceSummary{Type: model.PipelineRunSourceTypeWebhook, ActorType: model.EventActorTypeSystem, Summary: "Incoming orders", Entrypoint: model.PipelineRunSourceEntrypointWebhook, RootRunSlug: "root", AttemptNumber: 1}
	require.Nil(t, toAPIPipelineRunSourceSummary(source))
	source.Webhook = &pipelinerun.RunSourceWebhookSummary{
		TriggerSlug: "incoming", TriggerRevision: 2, DeliveryID: "order-1", PayloadDigest: strings.Repeat("a", 64), PayloadSizeBytes: 42, ReceivedAt: now, VerificationStatus: "unverified",
	}
	require.Nil(t, toAPIPipelineRunSourceSummary(source))
	source.Webhook.VerificationStatus = "verified"
	summary := toAPIPipelineRunSourceSummary(source)
	require.NotNil(t, summary)
	webhook, err := summary.AsPipelineRunWebhookSourceSummary()
	require.NoError(t, err)
	require.Equal(t, api.PipelineRunSourceWebhookSummary{
		TriggerSlug: "incoming", TriggerRevision: 2, DeliveryId: "order-1", PayloadDigest: strings.Repeat("a", 64), PayloadSizeBytes: 42, ReceivedAt: now, VerificationStatus: "verified",
	}, webhook.Webhook)

	source.Entrypoint = model.PipelineRunSourceEntrypointAPI
	require.Nil(t, toAPIPipelineRunSourceSummary(source), "mismatched entrypoint must not be published")
}

func TestPipelineRunSourceRequiresKnownScheduleMisfire(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	source := pipelinerun.RunSourceSummary{Type: model.PipelineRunSourceTypeSchedule, ActorType: model.EventActorTypeSystem, Summary: "Nightly", Entrypoint: model.PipelineRunSourceEntrypointScheduler, RootRunSlug: "root", AttemptNumber: 1}
	require.Nil(t, toAPIPipelineRunSourceSummary(source))
	source.Schedule = &pipelinerun.RunSourceScheduleSummary{TriggerSlug: "nightly", TriggerRevision: 1, Cron: "0 2 * * *", Timezone: "UTC", ScheduledFireAt: now, ActualFireAt: now.Add(time.Hour)}
	require.Nil(t, toAPIPipelineRunSourceSummary(source), "unknown misfire result")
	source.Schedule.MisfireResult = model.PipelineTriggerScheduleMisfireResultFireOnce
	summary := toAPIPipelineRunSourceSummary(source)
	require.NotNil(t, summary)
	scheduled, err := summary.AsPipelineRunScheduleSourceSummary()
	require.NoError(t, err)
	require.Equal(t, api.PipelineRunScheduleMisfireResultFireOnce, scheduled.Schedule.MisfireResult)
	require.Equal(t, now.Add(time.Hour), scheduled.Schedule.ActualFireAt)

	source.Entrypoint = model.PipelineRunSourceEntrypointAPI
	require.Nil(t, toAPIPipelineRunSourceSummary(source), "mismatched entrypoint must not be published")
}
