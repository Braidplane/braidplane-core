package datasourcessvc

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	repods "github.com/Braidplane/braidplane-core/postgres/datasources"
)

func TestDelegatedConnectionTimeoutConfig(t *testing.T) {
	s := &service{}
	for _, tc := range []struct {
		kind  model.DataSourceType
		field string
		saved string
	}{
		{model.DataSourceTypePostgres, "connect_timeout", `{"host":"db.example.test","port":5432,"database":"fixture","ssl_mode":"verify-full"}`},
		{model.DataSourceTypeMySQL, "connect_timeout", `{"host":"db.example.test","port":3306,"database":"fixture"}`},
		{model.DataSourceTypeMongoDB, "connect_timeout", `{"host":"db.example.test","port":27017,"database":"fixture"}`},
		{model.DataSourceTypeFTP, "connect_timeout", `{"host":"ftp.example.test","port":21,"base_path":"/exports"}`},
		{model.DataSourceTypeBigQuery, "timeout_seconds", `{"project_id":"fixture-project","default_dataset":"fixture"}`},
		{model.DataSourceTypeHTTP, "timeout_seconds", `{"base_url":"https://api.example.test","health_path":"/health"}`},
		{model.DataSourceTypeHubSpot, "timeout_seconds", `{}`},
		{model.DataSourceTypeS3, "timeout_seconds", `{"region":"us-east-1","bucket":"fixture","prefix":"exports/"}`},
	} {
		t.Run(tc.kind.String(), func(t *testing.T) {
			var config map[string]json.RawMessage
			require.NoError(t, json.Unmarshal([]byte(tc.saved), &config))
			config[tc.field] = json.RawMessage("25")
			candidate, err := json.Marshal(config)
			require.NoError(t, err)
			source := &repods.DataSource{Type: tc.kind, Config: []byte(tc.saved)}
			actual, err := s.connectionTimeoutConfig(source, 25)
			require.NoError(t, err)
			require.JSONEq(t, string(candidate), string(actual))
			source.Config = actual
			reset, err := s.connectionTimeoutConfig(source, 0)
			require.NoError(t, err)
			require.JSONEq(t, tc.saved, string(reset))
		})
	}

	t.Run("connector disabled", func(t *testing.T) {
		registry, err := connector.NewRegistry([]string{"http"}, nil)
		require.NoError(t, err)
		s := &service{connectorRegistry: registry}
		config := []byte(`{"host":"db.example.test","port":5432,"database":"fixture","connect_timeout":25}`)
		_, err = s.connectionTimeoutConfig(&repods.DataSource{Type: model.DataSourceTypePostgres, Config: config}, 25)
		require.ErrorIs(t, err, connector.ErrConnectorUnavailable)
	})
}
