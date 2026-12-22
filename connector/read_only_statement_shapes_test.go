package connector

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
)

func TestReadOnlyRejectsIncompleteProviderStatements(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		provider model.DataSourceType
		payload  string
	}{
		{model.DataSourceTypePostgres, `[]`},
		{model.DataSourceTypeHTTP, `{"method":false}`},
		{model.DataSourceTypeMongoDB, `[]`},
		{model.DataSourceTypeMongoDB, `{"operation":null}`},
		{model.DataSourceTypeHubSpot, `{`},
		{model.DataSourceTypeStripe, `{"operation":"delete"}`},
	} {
		require.False(t, DirectOperationIsReadOnly(tc.provider, []byte(tc.payload)), "%s %s", tc.provider, tc.payload)
	}
}

func TestReadOnlySQLQuotedContentAndTrailingWrites(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		provider model.DataSourceType
		query    string
	}{
		{model.DataSourceTypeBigQuery, `SELECT """a "quoted" word; DELETE FROM items"""`},
		{model.DataSourceTypeBigQuery, `SELECT "a \"quoted\" word; DELETE FROM items"`},
		{model.DataSourceTypePostgres, `SELECT 'it''s a read; DELETE FROM items'`},
	} {
		for _, suffix := range []string{"", "; DELETE FROM items"} {
			raw, err := json.Marshal(map[string]string{"sql": tc.query + suffix})
			require.NoError(t, err)
			require.Equal(t, suffix == "", DirectOperationIsReadOnly(tc.provider, raw), "%s", raw)
		}
	}
}
