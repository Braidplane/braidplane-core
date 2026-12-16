package connector

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
)

func TestDelegatedSavedRead(t *testing.T) {
	const project = `{"project_id":"saved-project"}`
	const warehouse = `{"account":"synthetic-account","database":"DB","schema":"PUBLIC","warehouse":"WH","role":"READER"}`
	const database = `{"host":"mongo.example.test","port":27017,"database":"orders"}`
	for _, tc := range []struct {
		id                      model.DataSourceType
		config, allowed, denied string
	}{
		{model.DataSourceTypeBigQuery, project, `{"sql":"SELECT * FROM analytics.orders"}`, `{"sql":"SELECT * FROM analytics.orders","format":"file"}`},
		{model.DataSourceTypeSnowflake, warehouse, `{"type":"snowflake","sql":"SELECT id FROM ORDERS"}`, `{"type":"snowflake","sql":"SELECT id FROM OTHER.PUBLIC.ORDERS"}`},
		{model.DataSourceTypeMongoDB, database, `{"operation":"find","collection":"orders"}`, `{"operation":"find","collection":"system.views"}`},
		{model.DataSourceTypeGit, `{"repo_url":"https://example.test/orders.git","default_branch":"main"}`, `{"operation":"read"}`, `{"operation":"write"}`},
	} {
		t.Run(tc.id.String(), func(t *testing.T) {
			require.True(t, SupportsDelegatedSavedRead(tc.id, []byte(tc.config), []byte(tc.allowed)))
			require.False(t, SupportsDelegatedSavedRead(tc.id, []byte(tc.config), []byte(tc.denied)))
			require.False(t, SupportsDelegatedSavedRead(tc.id, nil, []byte(tc.allowed)))
		})
	}
	require.False(t, SupportsDelegatedSavedRead("example/custom", nil, []byte(`{"method":"GET"}`)))
}
