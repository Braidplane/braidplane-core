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
			{Id: "acme/fixture-connector-level", Name: "Other Connector", Availability: available},
			{Id: "mysql", Availability: disabled},
		},
	}
	var out bytes.Buffer
	require.NoError(t, DataSourceCreateForm("acme", "dev", form).Render(t.Context(), &out))
	html := out.String()

	require.Contains(t, html, "Set up HubSpot")
	require.Contains(t, html, `data-ds-choice="hubspot"`)
	require.Contains(t, html, `data-ds-choice="acme/fixture-connector"`)
	for _, scope := range []string{"picker", "setup"} {
		target := scope + "-maturity-acme/fixture-connector-level"
		require.Equal(t, 1, strings.Count(html, `id="`+target+`"`))
		require.Contains(t, html, `id="`+target+`" popover="auto"`)
		require.Contains(t, html, `popovertarget="`+target+`"`)
	}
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
	require.Contains(t, html, "Current tagged workflow qualification is unverified for this scope.")
	require.Contains(t, html, "Unverified")

	out.Reset()
	form.Type = "mysql"
	require.NoError(t, DataSourceCreateForm("acme", "dev", form).Render(t.Context(), &out))
	require.Contains(t, out.String(), `data-ds-setup aria-labelledby="data-source-connector-setup-heading" hidden disabled`)
	require.NotContains(t, out.String(), "Set up MySQL")
}

func TestStripeMaturityAppearsBeforeAuthentication(t *testing.T) {
	var out bytes.Buffer
	form := DataSourceCreateFormData{Type: "stripe", StripeMode: "live"}
	require.NoError(t, DataSourceCreateForm("acme", "dev", form).Render(t.Context(), &out))
	html := out.String()

	_, picker, found := strings.Cut(html, `data-ds-choice="stripe"`)
	require.True(t, found)
	picker, summary, found := strings.Cut(picker, `id="connector-summary-stripe"`)
	require.True(t, found)
	summary, _, _ = strings.Cut(summary, "</p>")
	require.NotContains(t, summary, "Each read returns one page")
	trigger, popover, found := strings.Cut(picker, `id="picker-maturity-stripe"`)
	require.True(t, found)
	popover, _, _ = strings.Cut(popover, "</div>")
	require.Contains(t, trigger, "Preview")
	require.Contains(t, trigger, `aria-label="Maturity details for Stripe" aria-describedby="level-picker-maturity-stripe" popovertarget="picker-maturity-stripe"`)
	require.Contains(t, popover, `popover="auto"`)
	require.Contains(t, popover, "Each read returns one page")
	require.Contains(t, popover, "Use a seeded event_created watermark with whole-second overlap")
	require.Contains(t, popover, "Provider modes: test, live")

	_, setup, found := strings.Cut(html, "data-ds-setup-header")
	require.True(t, found)
	notice, mode, found := strings.Cut(setup, `name="stripe_mode"`)
	require.True(t, found)
	require.Contains(t, notice, `popovertarget="setup-maturity-stripe"`)
	require.Contains(t, notice, "Stripe invoice sync to PostgreSQL (Preview)")
	require.Contains(t, notice, "Provider modes: test, live")
	require.Contains(t, notice, "Credential methods: OAuth, Restricted API key.")
	require.Contains(t, notice, "Creation windows miss changes to older invoices. Reconcile event windows by ID and handle deleted rows separately.")
	require.Contains(t, mode, `value="live" selected`)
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
