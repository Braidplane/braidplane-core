package views

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
)

func TestCompletionSubscriptionsShowGrantStateAndDestination(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		enabled, grant          bool
		condition, state, label string
	}{
		{true, true, "success", "Enabled", "Success"},
		{true, false, "final_failure", "Revoked", "Final failure"},
		{false, false, "success", "Disabled", "Success"},
	} {
		connections := PipelineConnections{
			Nodes: []PipelineConnectionNode{{Slug: "load", Href: "/load"}, {Slug: "report", Href: "/report"}},
			Edges: []PipelineConnectionEdge{{
				From: "load", To: "report", TriggerSlug: "notify", TriggerHref: "/notify",
				Condition: tc.condition, State: PipelineConnectionState(tc.enabled, tc.grant),
			}},
		}
		var out bytes.Buffer
		require.NoError(t, PipelineConnectionsList(connections).Render(t.Context(), &out))
		for _, want := range []string{`href="/load">load`, `href="/report">report`, `href="/notify">notify`, ">" + tc.state + "<", ">" + tc.label + "<"} {
			require.Contains(t, out.String(), want)
		}
	}
}

func TestUnavailableSubscriptionsDoNotImplyEmptyConfiguration(t *testing.T) {
	t.Parallel()
	connections := PipelineConnections{Unavailable: true, Message: "Subscriptions could not be loaded"}
	PipelineConnectionsCanvas(&connections)
	var out bytes.Buffer
	require.NoError(t, PipelineConnectionsPanel().Render(WithPipelineConnections(t.Context(), connections), &out))
	require.Contains(t, out.String(), connections.Message)
	require.NotContains(t, out.String(), "No completion subscriptions")
	require.NotContains(t, out.String(), "pipeline-subscription-list")
}

func TestBindingDisabledWithoutCompatibleTarget(t *testing.T) {
	t.Parallel()
	connector := "example/orders"
	row := DataSourceBindingRow{
		RefSlug: "archive", RefAvailable: true, OperationTypes: []string{"registered"},
		RequiredCapabilities: []api.DataSourceRefCapability{api.DataSourceRefCapabilityPipelineSink},
	}
	source := api.DataSource{Slug: "orders", Type: api.DataSourceTypeRegistered, ConnectorId: &connector, IsActive: true}
	options := dataSourceBindingOptions(row, []api.DataSource{source}, "")
	require.Empty(t, options)
	for _, tc := range []struct {
		unavailable bool
		options     []DataSourceBindingOption
		message     string
	}{
		{false, options, "No compatible active data source is available."},
		{true, []DataSourceBindingOption{{Slug: "cached", Compatible: true}}, "Data-source options could not be loaded."},
	} {
		cell := DataSourceBindingCell{EnvironmentSlug: "dev", Options: tc.options}
		var out bytes.Buffer
		require.NoError(t, DataSourceBindingCellControl(
			"shop", "sales", "daily", "dev", row, cell, tc.unavailable,
			NewOrganizationPermissions("datasources:update"), false, false,
		).Render(t.Context(), &out))
		require.Contains(t, out.String(), tc.message)
		require.Regexp(t, `<select [^>]* disabled[^>]*>`, out.String())
		require.Regexp(t, `<button [^>]* disabled[^>]*>Bind</button>`, out.String())
	}
}
