package views

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
	"github.com/Braidplane/braidplane-core/pkg/ptr"
)

func TestSlackDestinationTestRequiresListedActiveConnection(t *testing.T) {
	t.Parallel()

	destination := api.AlertDestination{
		Slug: "oncall", Type: api.AlertDestinationTypeSlack, Enabled: true,
		NonSecretConfig: testAlertDestinationConfig(t, map[string]any{"connection_slug": "ops"}),
	}
	connections := []api.NotificationConnection{
		{Slug: "other", Provider: api.NotificationProviderSlack, Status: api.CredentialStatusActive},
		{Slug: "ops", Name: "Operations", Provider: api.NotificationProviderSlack, Status: api.CredentialStatusActive},
	}
	var out bytes.Buffer
	render := func(choices []api.NotificationConnection) string {
		t.Helper()
		out.Reset()
		require.NoError(t, AlertDestinationList("acme", []api.AlertDestination{destination}, choices,
			AlertEditFormOverrides{}, NewOrganizationPermissions("alert_destinations:update")).Render(t.Context(), &out))
		return out.String()
	}
	missing := render(connections[:1])
	require.Contains(t, missing, `value="ops" selected>ops (unavailable)`)
	require.Contains(t, missing, "disabled>Test</button>")
	connected := render(connections)
	require.Contains(t, connected, `value="ops" selected>Operations`)
	require.NotContains(t, connected, "ops (unavailable)")
	require.Contains(t, connected, `action="/orgs/acme/alerts/destinations/oncall/test"`)
	require.Contains(t, connected, `type="submit">Test</button>`)
}

func TestEmailRecipientSummaryIgnoresIncompleteEntries(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		recipients   any
		legacy, want string
	}{
		{" ops@example.test ", "old@example.test", "ops@example.test"},
		{"  ", " fallback@example.test ", "fallback@example.test"},
		{[]any{map[string]any{}, map[string]any{"email": nil}, "  "}, "", "-"},
	} {
		destination := api.AlertDestination{
			Type:            api.AlertDestinationTypeEmail,
			NonSecretConfig: testAlertDestinationConfig(t, map[string]any{"recipients": tc.recipients, "to": tc.legacy}),
		}
		require.Equal(t, tc.want, AlertDestinationRecipientLabel(destination))
	}
	require.Equal(t, "-", AlertDestinationRecipientLabel(api.AlertDestination{}))
}

func TestReadOnlyPolicyShowsPartialScopeWithoutManagementLinks(t *testing.T) {
	t.Parallel()

	policy := api.AlertPolicy{
		Slug: "failures", Scope: api.AlertPolicyScopeProjectEnvironment, EnvironmentSlug: ptr.Ptr("prod"),
		SourceKind:   ptr.Ptr(api.AlertPolicySourceKind("pipeline_run")),
		SourceAction: ptr.Ptr(api.AlertPolicySourceAction("execute")),
		SourceRef:    ptr.Ptr(" imports "),
	}
	permissions := NewOrganizationPermissions("alert_policies:read")
	var out bytes.Buffer
	require.NoError(t, AlertPolicyList("acme", nil, []api.AlertPolicy{policy}, AlertEditFormOverrides{}, permissions, permissions).Render(t.Context(), &out))
	html := out.String()
	require.Contains(t, html, ">prod</p>")
	require.Contains(t, html, "Pipeline run / Execute / imports")
	require.Contains(t, html, "No actions")
	require.NotContains(t, html, "View condition notifications")
	require.NotContains(t, html, ">Edit</button>")
	require.NotContains(t, html, ">Delete</button>")
	policy.EnvironmentSlug = nil
	require.Equal(t, "-", AlertPolicyScopeTargetLabel(policy))
	policy.ProjectSlug = ptr.Ptr("ops")
	require.Equal(t, "ops", AlertPolicyScopeTargetLabel(policy))
	policy.Scope = api.AlertPolicyScopeProject
	require.Equal(t, "ops", AlertPolicyScopeTargetLabel(policy))
	policy.ProjectSlug = nil
	require.Equal(t, "-", AlertPolicyScopeTargetLabel(policy))
}

func TestSourcePolicySelectorsRetainSelectionsAcrossIncompleteMetadata(t *testing.T) {
	t.Parallel()

	form := AlertPolicyFormData{
		Scope: string(api.AlertPolicyScopeProjectEnvironment), ProjectSlug: "ops", EnvironmentSlug: "prod",
		PolicyKind: string(AlertPolicyKindSource), SourceKind: "api",
		SourceAction: "sla_missed",
		SourceRef:    "imports",
	}
	options := AlertPolicyDynamicOptions{
		Projects: []AlertFormOption{{}}, SourceMetadata: []api.AlertPolicySourceMetadata{
			{SourceKind: api.EventEntityTypeUnknown},
			{SourceKind: "pipeline"},
			{
				SourceKind:    "api",
				SourceActions: []api.EventAction{api.EventActionUnknown, "sla_missed"},
			},
		},
		SourceRefs: []AlertFormOption{{}},
	}
	require.True(t, AlertPolicyShouldLoadSelectorOptions(form, options))
	options.Environments = []AlertFormOption{{}}
	var out bytes.Buffer
	require.NoError(t, AlertPolicySelectorFields("acme", "source-selector", form, options).Render(t.Context(), &out))
	for _, choice := range []string{"ops", "prod", "imports", "API", "SLA missed"} {
		require.Contains(t, out.String(), "selected>"+choice+"</option>")
	}
	require.NotContains(t, out.String(), ">Unknown</option>")
}
