package backend

import (
	"testing"

	"github.com/stretchr/testify/require"

	backendconfig "github.com/Braidplane/braidplane-core/config/backend"
	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
)

func TestHubSpotRegistrationMethodAvailability(t *testing.T) {
	cfg := &backendconfig.Config{}
	registry, err := newConnectorRegistry(cfg, nil)
	require.NoError(t, err)
	id := model.DataSourceTypeHubSpot
	require.Equal(t, connector.Available, registry.Availability(id, "").Code)
	require.Equal(t, connector.Available, registry.Availability(id, connector.MethodToken).Code)
	require.Equal(t, connector.MissingSetup, registry.Availability(id, connector.MethodOAuth).Code)
	require.ErrorIs(t, registry.RequireRuntime(id, []byte(`{"access_token":"synthetic"}`)), connector.ErrConnectorUnavailable)
	require.NoError(t, registry.RequireRuntime(id, []byte(`{"private_app_token":"synthetic"}`)))

	cfg.HubSpot.DisablePrivateAppTokens = true
	registry, err = newConnectorRegistry(cfg, nil)
	require.NoError(t, err)
	require.Equal(t, connector.MissingSetup, registry.Availability(id, "").Code)
	require.Equal(t, connector.OperatorDisabled, registry.Availability(id, connector.MethodToken).Code)

	cfg.HubSpot.OAuthClientID = "synthetic-id"
	registry, err = newConnectorRegistry(cfg, nil)
	require.NoError(t, err)
	require.Equal(t, connector.Available, registry.Availability(id, "").Code)
	require.NoError(t, registry.RequireRuntime(id, []byte(`{"access_token":"synthetic"}`)))
	require.ErrorIs(t, registry.RequireRuntime(id, []byte(`{"private_app_token":"synthetic"}`)), connector.ErrConnectorUnavailable)

	cfg.Connectors.Enabled = []string{"postgres"}
	registry, err = newConnectorRegistry(cfg, nil)
	require.NoError(t, err)
	require.Equal(t, connector.OperatorDisabled, registry.Availability(id, connector.MethodOAuth).Code)
}
