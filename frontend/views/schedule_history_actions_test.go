package views

import (
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
	"github.com/Braidplane/braidplane-core/pkg/ptr"
)

func TestScheduleEmptyStatePreservesRuntimeOnNextAction(t *testing.T) {
	t.Parallel()

	var out bytes.Buffer
	render := func(filters PipelineScheduleFilters) string {
		t.Helper()
		out.Reset()
		require.NoError(t, PipelineSchedulesPageContent("acme", "ops", "prod", nil, filters, PipelineScheduleSelectedDetail{}, nil, nil).Render(t.Context(), &out))
		return out.String()
	}
	empty := render(PipelineScheduleFilters{})
	require.Contains(t, empty, "No pipeline triggers yet")
	require.Contains(t, empty, `href="/orgs/acme/projects/ops/pipelines?environment_slug=prod">View pipelines</a>`)
	require.NotContains(t, empty, "Clear filters")
	filtered := render(PipelineScheduleFilters{PipelineSlug: "sync", Enabled: "paused"})
	require.Contains(t, filtered, "No triggers match these filters")
	require.Contains(t, filtered, "pipeline sync / paused")
	require.Contains(t, filtered, `hx-get="/orgs/acme/projects/ops/schedules?environment_slug=prod"`)
	require.Contains(t, filtered, ">Clear filters</a>")
	require.NotContains(t, filtered, "View pipelines")
}

func TestScheduleFireHistoryDistinguishesMissingPendingAndSkippedRuns(t *testing.T) {
	t.Parallel()

	selected := PipelineScheduleSelectedDetail{
		Slug: "daily", Trigger: &api.PipelineTrigger{Slug: "daily", Type: api.PipelineTriggerTypeSchedule},
		Fires: []api.PipelineScheduleFire{
			{Status: "succeeded", MisfireResult: "on_time", RunSlug: ptr.Ptr(" run-a "), SourceEventSlug: ptr.Ptr(" event-a ")},
			{Status: "failed", MisfireResult: "fire_once", RunSlug: ptr.Ptr(" "), ErrorSummary: ptr.Ptr(" failed to start ")},
			{Status: "skipped", MisfireResult: "skipped"},
			{Status: "claimed", MisfireResult: "on_time"},
		},
	}
	var out bytes.Buffer
	ctx := WithEntityPageURL(t.Context(), "/?section=history")
	require.NoError(t, PipelineScheduleDetailContent("acme", "ops", "prod", selected).Render(ctx, &out))
	rows := strings.Split(out.String(), "</tr>")
	require.Len(t, rows, 6)
	success, failed, skipped, claimed := rows[1], rows[2], rows[3], rows[4]
	require.Contains(t, success, `badge-success badge-outline">succeeded</span>`)
	require.Contains(t, success, `href="/orgs/acme/projects/ops/runs/run-a?environment_slug=prod">run-a</a>`)
	require.Contains(t, success, ">event-a</td>")
	require.Contains(t, failed, ">failed to start</span>")
	require.Contains(t, failed, `badge-error badge-outline">Missing run link</span>`)
	require.Contains(t, failed, `badge-warning badge-outline">fire_once</span>`)
	require.Contains(t, skipped, `badge-ghost badge-outline">skipped</span>`)
	require.Contains(t, skipped, ">Skipped fire</span>")
	require.Contains(t, claimed, ">No run yet</span>")
	for _, row := range []string{failed, skipped, claimed} {
		require.Contains(t, row, ">No source event</td>")
		require.NotContains(t, row, "/runs/")
	}
}

func TestPausedScheduleShowsPinnedVersionAndRetryLimits(t *testing.T) {
	t.Parallel()

	trigger := api.PipelineTrigger{
		Slug: "daily", Type: api.PipelineTriggerTypeSchedule, PipelineSlug: "sync",
		VersionPolicy:    api.PipelineTriggerResolvedVersionPolicy{Mode: "pinned", PinnedVersionHash: ptr.Ptr("abcdef1234567890")},
		RuntimeInputKeys: []string{"region", "batch"},
		RetryPolicy: api.PipelineTriggerRetryPolicy{
			Enabled: true, MaxAttempts: 3, BackoffStrategy: "exponential",
			InitialDelaySeconds: 5, MaxDelaySeconds: 30,
			MaxElapsedSeconds: ptr.Ptr(90), Jitter: ptr.Ptr(true),
			RetryableFailureKinds: []api.PipelineTriggerRetryFailureKind{"platform", "data_source"},
		},
	}
	var out bytes.Buffer
	selected := PipelineScheduleSelectedDetail{Slug: trigger.Slug, Trigger: &trigger}
	require.NoError(t, PipelineScheduleDetailContent("acme", "ops", "", selected).Render(t.Context(), &out))
	html := out.String()
	require.Contains(t, html, `href="/orgs/acme/projects/ops/pipelines/sync">Open pipeline</a>`)
	require.Contains(t, html, ">paused</p>")
	require.Contains(t, html, ">pinned / abcdef123456</p>")
	require.Contains(t, html, "region, batch")
	require.Contains(t, html, "3 attempts / exponential")
	require.Contains(t, html, "initial 5s / max 30s / elapsed 90s / jitter enabled")
	require.Contains(t, html, "platform, data_source")
	out.Reset()
	require.NoError(t, PipelineSchedulesPageContent("acme", "ops", "prod", []api.PipelineTrigger{trigger},
		PipelineScheduleFilters{}, PipelineScheduleSelectedDetail{}, nil, nil).Render(t.Context(), &out))
	require.Contains(t, out.String(), `badge-warning badge-outline">paused</span>`)
}

func TestWebhookHistoryLinksRunWithoutOfferingReplay(t *testing.T) {
	t.Parallel()

	selected := PipelineScheduleSelectedDetail{Slug: "hook", Deliveries: []api.PipelineWebhookDelivery{
		{DeliveryId: "done", Status: "succeeded", LinkedRunSlug: ptr.Ptr("sync-a")},
		{DeliveryId: "busy", Status: "running"},
		{DeliveryId: "pending", Status: "queued"},
		{DeliveryId: "rejected", Status: "rejected", FailureReason: ptr.Ptr("invalid payload")},
		{DeliveryId: "failed", Status: "failed", FailureKind: ptr.Ptr(api.PipelineWebhookDeliveryFailureKind("platform"))},
	}}
	var out bytes.Buffer
	require.NoError(t, PipelineWebhookDeliveryHistory("acme", "ops", "stage", PipelineScheduleFilters{}, selected).Render(t.Context(), &out))
	html := out.String()
	require.Contains(t, html, `href="/orgs/acme/projects/ops/runs/sync-a?environment_slug=stage"`)
	require.Contains(t, html, `badge-success">succeeded</span>`)
	require.Contains(t, html, `badge-info">running</span>`)
	require.Contains(t, html, `badge-warning">queued</span>`)
	require.Contains(t, html, ">invalid payload</td>")
	require.Contains(t, html, ">platform</td>")
	require.NotContains(t, html, "/replay")
}
