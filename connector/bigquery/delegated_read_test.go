package bigquery

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDelegatedBigQueryReadBindsOnlyTheSavedProject(t *testing.T) {
	config := Config{ProjectID: "saved-project", Location: "EU"}
	sql := "SELECT id, `priority` FROM analytics.orders WHERE priority >= {{minimum}} AND name = 'Example; value' ORDER BY id DESC LIMIT 10;"
	table, bound, err := delegatedTableRead(config, sql)
	require.NoError(t, err)
	require.Equal(t, "saved-project", table.ProjectID)
	require.Equal(t, "analytics", table.DatasetID)
	require.Equal(t, "orders", table.TableID)
	require.Equal(t, "EU", table.Location)
	require.Equal(t, "SELECT id, `priority` FROM `saved-project.analytics.orders` WHERE priority >= {{minimum}} AND name = 'Example; value' ORDER BY id DESC LIMIT 10;", bound)
	_, same, err := delegatedTableRead(config, "SELECT * FROM `saved-project.analytics.orders`")
	require.NoError(t, err)
	require.Equal(t, "SELECT * FROM `saved-project.analytics.orders`", same)

	for _, query := range []string{
		"SELECT * FROM `other-project.analytics.orders`",
		"SELECT * FROM `saved-project.analytics.orders*`",
		"SELECT analytics.remote_operation(id) FROM analytics.orders",
		"SELECT * FROM EXTERNAL_QUERY('remote','SELECT 1')",
		"SELECT * FROM analytics.orders WHERE id IN (SELECT id FROM elsewhere.orders)",
		"SELECT * FROM analytics.orders; EXPORT DATA AS SELECT * FROM analytics.orders",
		"SELECT * FROM analytics.orders WHERE id = 'unclosed\\' OR TRUE",
		"SELECT * FROM analytics.orders /* extra */",
	} {
		_, _, err := delegatedTableRead(config, query)
		require.Error(t, err, "%s", query)
	}
}

func TestDelegatedBigQueryReadRequiresRowsAndOfficialEndpoints(t *testing.T) {
	statement := map[string]string{"sql": "SELECT * FROM analytics.orders"}
	config := []byte(`{"project_id":"saved-project"}`)
	raw, err := json.Marshal(statement)
	require.NoError(t, err)
	require.True(t, SupportsDelegatedSavedRead(config, raw))
	require.False(t, SupportsDelegatedSavedRead([]byte(`{"project_id":"saved-project","base_url":"https://unrelated.example.test"}`), raw))
	statement["format"] = "file"
	raw, err = json.Marshal(statement)
	require.NoError(t, err)
	require.False(t, SupportsDelegatedSavedRead(config, raw))
}
