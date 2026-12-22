package connector

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
)

func TestOverrideResolutionRejectsMalformedInputsBeforeConstruction(t *testing.T) {
	base := func(context.Context, model.DataSourceType, []byte, []byte) (Connector, error) {
		t.Fatal("invalid provider inputs reached constructor")
		return noopTestConnector{}, nil
	}
	factory := NewConnectorWithSnowflakeDefaults(base, SnowflakeDefaults{WIFSocketPath: "unused.sock"})
	factory = NewConnectorWithHubSpotDefaults(factory, HubSpotDefaults{BaseURL: "https://crm.invalid"})
	factory = NewConnectorWithBigQueryDefaults(factory, BigQueryDefaults{BaseURL: "https://query.invalid"})
	for _, tc := range []struct {
		provider            model.DataSourceType
		config, credentials string
	}{
		{model.DataSourceTypeBigQuery, "[]", "{}"},
		{model.DataSourceTypeHubSpot, "[]", "{}"},
		{model.DataSourceTypeSnowflake, "{}", "{"},
		{model.DataSourceTypeSnowflake, "{}", `{"auth_type":"unsupported"}`},
		{model.DataSourceTypeSnowflake, `{"account":"fixture"}`, `{"auth_type":"workload_identity"}`},
	} {
		conn, err := factory(t.Context(), tc.provider, []byte(tc.config), []byte(tc.credentials))
		require.Error(t, err)
		require.Nil(t, conn)
	}
}

func TestOverrideResolutionRoutesOnlyMatchingProvider(t *testing.T) {
	calls := 0
	base := func(_ context.Context, id model.DataSourceType, config, credentials []byte) (Connector, error) {
		calls++
		require.JSONEq(t, `{"key":"fixture"}`, string(credentials))
		var fields map[string]any
		require.NoError(t, json.Unmarshal(config, &fields))
		switch id {
		case model.DataSourceTypeHubSpot:
			require.Equal(t, "https://crm.invalid", fields["base_url"])
			require.NotContains(t, fields, "token_url")
		case model.DataSourceTypeBigQuery:
			require.Equal(t, "https://query.invalid", fields["base_url"])
			require.Equal(t, "https://token.invalid", fields["token_url"])
		default:
			require.Equal(t, map[string]any{"original": true}, fields)
		}
		return noopTestConnector{}, nil
	}
	factory := NewConnectorWithHubSpotDefaults(base, HubSpotDefaults{BaseURL: " https://crm.invalid "})
	factory = NewConnectorWithBigQueryDefaults(factory, BigQueryDefaults{BaseURL: "https://query.invalid", TokenURL: "https://token.invalid"})
	factory = NewConnectorWithSnowflakeDefaults(factory, SnowflakeDefaults{WIFSocketPath: "unused.sock"})
	for id, config := range map[model.DataSourceType]string{
		model.DataSourceTypeHubSpot: "null", model.DataSourceTypeBigQuery: "", model.DataSourceTypeHTTP: `{"original":true}`,
	} {
		conn, err := factory(t.Context(), id, []byte(config), []byte(`{"key":"fixture"}`))
		require.NoError(t, err)
		require.NoError(t, conn.Close())
	}
	require.Equal(t, 3, calls)
}
