package views

import (
	"testing"

	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
)

func TestDataSourceRecoveryLabelsReflectCredentialState(t *testing.T) {
	t.Parallel()
	source := api.DataSource{Type: api.DataSourceTypeHttp, Credential: &api.CredentialMetadata{Kind: api.Oauth2Grant, Status: api.CredentialStatusPending}}
	require.Equal(t, "Connect HTTP API", DataSourceProviderOAuthActionLabel(source))
	source.Credential.Status = api.CredentialStatusActive
	require.Equal(t, "Reconnect HTTP API", DataSourceProviderOAuthActionLabel(source))
	source.Type = api.DataSourceTypeStripe
	require.Equal(t, "Reconnect Stripe", DataSourceProviderOAuthActionLabel(source))
}

func TestSourceSchemaEmptyStatesAndReadOnlyPurpose(t *testing.T) {
	t.Parallel()
	require.Equal(t, "Schema import failed.", DataSourceSchemaEmptyMessage(api.DataSourceSchemaStatusFailed))
	require.Equal(t, "Imported schema contains no browseable metadata.", DataSourceSchemaEmptyMessage(api.DataSourceSchemaStatusReady))
	require.Equal(t, "Read data for queries and pipeline sources.", DataSourcePurposeLabel(api.DataSource{ReadOnly: true}))
}

func TestConnectorCatalogMissingBrowserCredentials(t *testing.T) {
	t.Parallel()
	available := api.ConnectorAvailability{Code: api.ConnectorAvailabilityCodeAvailable}
	form := DataSourceCreateFormData{Connectors: []api.ConnectorDescriptor{
		{Id: "bigquery", Availability: available, SupportsPipelineSource: true, SupportsPipelineSink: true, Methods: []api.ConnectorMethod{{Id: "credentials", Availability: available}}},
		{Id: "archive", SupportsPipelineSink: true, Availability: available},
	}}
	require.Equal(t, "Can read and write in pipelines", form.connectorCapability("bigquery"))
	require.Equal(t, "Can write in pipelines", form.connectorCapability("archive"))
	require.Contains(t, form.connectorUnavailableReason("bigquery"), "configure Google OAuth")
	methods := form.unavailableMethods("bigquery")
	require.Len(t, methods, 1)
	require.Equal(t, "credentials", methods[0].Id)
	require.NotNil(t, methods[0].Availability.Action)
	require.Equal(t, "Set up a service account through the API or CLI.", *methods[0].Availability.Action)
	require.Nil(t, form.Connectors[0].Methods[0].Availability.Action)
	form.ConnectorError = "Catalog unavailable"
	require.Empty(t, form.ConnectorChoices())
}

func TestDataSourceInventoryKeepsFilterAcrossPages(t *testing.T) {
	t.Parallel()
	for filter, label := range map[string]string{
		"ready": "Ready sources", "active": "Active sources", "attention": "Sources needing attention",
		"read_only": "Read-only sources", "read_write": "Read/write sources", "failed": "Sources with failed tests",
		"untested": "Untested sources", "with_queries": "Sources with queries",
	} {
		require.Equal(t, label, DataSourceListFilterLabel(filter))
		require.Equal(t, "/orgs/shop/data-sources?cursor=a%2Bb&environment_slug=dev&filter="+filter, DataSourcesListCursorFilteredHref("shop", "dev", "a+b", filter))
	}
	require.False(t, DataSourceMatchesListFilter(api.DataSource{}, "active"))
	require.True(t, DataSourceMatchesListFilter(api.DataSource{IsActive: true}, "active"))
	require.True(t, DataSourceMatchesListFilter(api.DataSource{}, ""))
}

func TestOpenAPIDraftEscapesOperationIdentity(t *testing.T) {
	t.Parallel()
	require.Equal(t, "/orgs/shop/queries?ds=orders&openapi_operation=list%2Forders%26page", OpenAPIOperationDraftHref("shop", "orders", "list/orders&page"))
}
