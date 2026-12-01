package model

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDataSourceTypeWireCompatibility(t *testing.T) {
	for _, test := range []struct {
		id   DataSourceType
		wire string
	}{
		{DataSourceTypeUnknown, `"unknown_type_should_not_be_used"`},
		{DataSourceTypePostgres, `"postgres"`},
		{DataSourceTypeGoogleWorkspace, `"google_workspace"`},
		{"example-co/token-feed", `"example-co/token-feed"`},
	} {
		raw, err := json.Marshal(test.id)
		require.NoError(t, err)
		require.Equal(t, test.wire, string(raw))
		var decoded DataSourceType
		require.NoError(t, json.Unmarshal(raw, &decoded))
		require.Equal(t, test.id, decoded)
	}

	legacy, err := DataSourceTypeString("POSTGRES")
	require.NoError(t, err)
	require.Equal(t, DataSourceTypePostgres, legacy)
}

func TestCustomDataSourceTypeSyntax(t *testing.T) {
	for _, value := range []string{
		"", "registered", "example/", "example/feed/name", "ACME/feed",
		"example/two--parts", "1example/feed", "example/feed_", "example/" + strings.Repeat("a", 89),
	} {
		require.False(t, DataSourceType(value).IsCustom(), value)
		_, err := DataSourceTypeString(value)
		require.Error(t, err, value)
	}
	custom, err := DataSourceTypeString("example-co/feed2")
	require.NoError(t, err)
	require.True(t, custom.IsCustom())
	require.False(t, custom.IsADataSourceType())
}
