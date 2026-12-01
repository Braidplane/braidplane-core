package datasourcessvc

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
)

func TestHubSpotUnavailableMethodsRejectDirectSetup(t *testing.T) {
	t.Parallel()

	id := model.DataSourceTypeHubSpot
	registry, err := connector.NewRegistry([]string{"hubspot"}, map[model.DataSourceType][]connector.ConnectionMethod{
		id: {
			{ID: connector.MethodToken, Availability: connector.Availability{Code: connector.OperatorDisabled}},
			{ID: connector.MethodOAuth, Availability: connector.Availability{Code: connector.MissingSetup}},
		},
	})
	require.NoError(t, err)
	service := &service{connectorRegistry: registry}
	_, err = service.StartProviderDataSourceInstall(t.Context(), "test-org", model.EventActor{}, "hubspot", &StartProviderDataSourceInstallParams{
		Name: "OAuth test", Type: id, ConfigJSON: []byte(`{}`),
	})
	require.ErrorIs(t, err, connector.ErrConnectorUnavailable)
	err = service.TestConnection(t.Context(), "test-org", &TestConnectionParams{
		Type: id, ConfigJSON: []byte(`{}`), Credentials: map[string]any{"private_app_token": "fixture"},
	})
	require.ErrorIs(t, err, connector.ErrConnectorUnavailable)
}
