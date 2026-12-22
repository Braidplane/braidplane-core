package views

import (
	"bytes"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
	"github.com/Braidplane/braidplane-core/pkg/ptr"
)

func TestNotificationAttemptHistorySeparatesFailuresFromProviderAcknowledgement(t *testing.T) {
	t.Parallel()

	queued := time.Date(2026, time.June, 1, 10, 0, 0, 0, time.UTC)
	attempts := map[string][]api.AlertDeliveryAttempt{"notice": {
		{
			Status: "failed", QueuedAt: queued, FailedAt: ptr.Ptr(queued.Add(time.Minute)),
			DestinationSlug: ptr.Ptr("ops"), AlertPolicySlug: ptr.Ptr("daily"),
		},
		{Status: "queued", QueuedAt: queued.Add(2 * time.Minute)},
		{Status: "deferred", QueuedAt: queued.Add(3 * time.Minute)},
	}}
	records := []api.NotificationRecord{
		{
			Slug: "notice", Severity: "info", LifecycleState: "open",
			SourceAction:     "execute",
			DispatchStatuses: []api.NotificationDispatchSummary{{DestinationSlug: "ops", Status: "deferred"}},
		},
		{Slug: "other", SourceEntityType: "pipeline_run"},
	}
	var out bytes.Buffer
	require.NoError(t, NotificationsPageContent("acme", records, attempts, false, "", "", NotificationFilters{},
		NewOrganizationPermissions("notifications:read"), "", "").Render(t.Context(), &out))
	html := out.String()
	require.Contains(t, html, `badge-info">Info</span>`)
	require.Contains(t, html, ">execute</p>")
	require.Contains(t, html, ">pipeline run</p>")
	require.Contains(t, html, "ops: Deferred")
	require.Contains(t, html, "3 recent attempts")
	require.Contains(t, html, `badge-error badge-outline">Failed</span>`)
	require.Contains(t, html, "failed 2026-06-01T10:01:00Z")
	require.Contains(t, html, `badge-info badge-outline">Queued</span>`)
	require.Contains(t, html, "queued 2026-06-01T10:02:00Z")
	require.Contains(t, html, `badge badge-outline">Deferred</span>`)
	require.NotContains(t, html, "Sent (provider acknowledged)")
	require.NotContains(t, html, "/orgs/acme/alerts")
	require.NotContains(t, html, ">Acknowledge</button>")
	require.NotContains(t, html, ">Resolve</button>")
}
