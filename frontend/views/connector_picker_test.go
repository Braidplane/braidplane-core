package views

import (
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
)

func TestConnectorPickerUsesRegisteredAvailability(t *testing.T) {
	available := api.ConnectorAvailability{Code: api.ConnectorAvailabilityCodeAvailable}
	reason, action := "OAuth is not configured.", "Ask the operator to set up OAuth."
	missing := api.ConnectorAvailability{Code: api.ConnectorAvailabilityCodeMissingOperatorSetup, Reason: &reason, Action: &action}
	disabled := api.ConnectorAvailability{Code: api.ConnectorAvailabilityCodeOperatorDisabled, Reason: &reason, Action: &action}
	form := DataSourceCreateFormData{
		Type: "hubspot", HubSpotAuthType: "private_app", PrivateAppToken: "synthetic-write-only-value",
		Connectors: []api.ConnectorDescriptor{
			{Id: "hubspot", Availability: available, SupportsPipelineSource: true, Methods: []api.ConnectorMethod{
				{Id: "token", Name: "Private app token", Availability: available},
				{Id: "oauth", Name: "Connect with OAuth", Availability: missing},
			}},
			{Id: "google_workspace", Availability: missing},
			{
				Id: "acme/fixture-connector", Name: "Fixture Connector", Availability: available,
				ForcedReadOnly: true, SupportsPipelineSource: true, Methods: []api.ConnectorMethod{
					{Id: "token", Name: "Access token", Availability: available, Secrets: &[]api.ConnectorField{{Key: "token", Label: "Access token"}}},
				}, Operations: &[]api.ConnectorReadOperation{},
			},
			{Id: "mysql", Availability: disabled},
		},
	}
	var out bytes.Buffer
	require.NoError(t, DataSourceCreateForm("acme", "dev", form).Render(t.Context(), &out))
	html := out.String()

	require.Contains(t, html, "Set up HubSpot")
	require.Contains(t, html, `data-ds-choice="hubspot"`)
	require.Contains(t, html, `data-ds-choice="acme/fixture-connector"`)
	require.Contains(t, html, `name="registered_secret_token"`)
	require.Contains(t, html, `value="private_app" selected`)
	_, hubSpotOptions, ok := strings.Cut(html, `data-provider-auth-select="hubspot">`)
	require.True(t, ok)
	hubSpotOptions, _, _ = strings.Cut(hubSpotOptions, "</select>")
	require.NotContains(t, hubSpotOptions, `value="oauth2"`)
	for _, unavailable := range []string{"google_workspace", "mysql"} {
		require.NotContains(t, html, `data-ds-choice="`+unavailable+`"`)
	}
	require.Contains(t, html, "Can read in pipelines.")
	require.Contains(t, html, "Show unavailable authentication methods")
	require.Contains(t, html, reason+" "+action)
	require.NotContains(t, html, form.PrivateAppToken)

	out.Reset()
	form.Type = "mysql"
	require.NoError(t, DataSourceCreateForm("acme", "dev", form).Render(t.Context(), &out))
	require.Contains(t, out.String(), `data-ds-setup aria-labelledby="data-source-connector-setup-heading" hidden disabled`)
	require.NotContains(t, out.String(), "Set up MySQL")
}

func TestConnectorPickerRequiresAccessibleManagedRepositories(t *testing.T) {
	form := DataSourceCreateFormData{GitHubConnectionAvailable: true, GitLabConnectionAvailable: true}
	for _, provider := range []string{"github", "gitlab"} {
		require.Contains(t, form.connectorUnavailableReason(provider), "access to a repository")
	}

	form.GitHubRepositories = []api.GitHubAppRepository{{Id: 42}}
	form.GitLabRepositories = []api.ProviderRepository{{Id: "42"}}
	for _, provider := range []string{"github", "gitlab"} {
		require.Empty(t, form.connectorUnavailableReason(provider))
	}
}
