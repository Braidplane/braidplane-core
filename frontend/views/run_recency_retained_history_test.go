package views

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
)

func TestRunRecencyKeepsRecoveryLinksWhenMonitoringIsDisabled(t *testing.T) {
	t.Parallel()
	disabled, recovered, retired := "capability_disabled", "qualifying_success", "deployment_replaced"
	slug := "recovered-import"
	inspection := &api.SuccessfulRunRecency{
		Configured: true, UnavailableReason: &disabled,
		Episodes: []api.SuccessfulRunRecencyEpisode{
			{},
			{ResolutionReason: &retired},
			{ResolutionReason: &recovered, RecoveryRunSlug: &slug},
		},
	}
	require.True(t, RecencyInspectable(WithRecencyInspection(t.Context(), inspection)))
	var out strings.Builder
	require.NoError(t, RunRecencyContent("acme", "ops", "prod", "import", inspection, true, true, "").Render(t.Context(), &out))
	page := out.String()
	require.Contains(t, page, "Monitoring is unavailable on this server. Retained evidence remains readable.")
	require.Contains(t, page, "No retained qualifying success")
	require.Contains(t, page, "Open episode")
	require.Contains(t, page, "Retired: deployment_replaced")
	require.Contains(t, page, "Recovered after a qualifying success")
	require.Contains(t, page, `href="/orgs/acme/projects/ops/runs/recovered-import?environment_slug=prod">recovered-import</a>`)
	require.NotContains(t, page, "Save expectation")
	require.NotContains(t, page, "Configure recency alerts")
}

func TestRunRecencyExplainsMissingExpectationOrDeployment(t *testing.T) {
	t.Parallel()
	for reason, label := range map[string]string{
		"not_configured":          "No expectation is configured for this target.",
		"expectation_disabled":    "This expectation is disabled.",
		"environment_unavailable": "The environment is unavailable.",
		"deployment_unavailable":  "There is no current deployment.",
		"unknown":                 "Current recency state is unavailable.",
	} {
		var out strings.Builder
		inspection := &api.SuccessfulRunRecency{CapabilityEnabled: true, UnavailableReason: &reason}
		require.NoError(t, RunRecencyContent("acme", "ops", "prod", "import", inspection, true, false, "").Render(t.Context(), &out))
		require.Contains(t, out.String(), label)
		require.NotContains(t, out.String(), "Save expectation")
	}
}
