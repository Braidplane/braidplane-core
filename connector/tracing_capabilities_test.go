package connector

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/require"

	httpconnector "github.com/Braidplane/braidplane-core/connector/http"
	"github.com/Braidplane/braidplane-core/connector/hubspot"
	"github.com/Braidplane/braidplane-core/connector/mongo"
	sqlconnector "github.com/Braidplane/braidplane-core/connector/sql"
	"github.com/Braidplane/braidplane-core/connector/stripe"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
)

type schemaProbe[S any] struct {
	noopTestConnector
	schema *S
}

func (p schemaProbe[S]) IntrospectSchema(ctx context.Context) (*S, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return p.schema, nil
}

func checkTracedSchema[S any](t *testing.T, provider model.DataSourceType) {
	t.Helper()
	probe := schemaProbe[S]{schema: new(S)}
	wrapped := wrapTracingConnector(probe, provider)
	introspector, ok := wrapped.(interface {
		IntrospectSchema(context.Context) (*S, error)
	})
	require.True(t, ok, provider.String())
	got, err := introspector.IntrospectSchema(t.Context())
	require.NoError(t, err)
	require.Same(t, probe.schema, got)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = introspector.IntrospectSchema(ctx)
	require.ErrorIs(t, err, context.Canceled)
}

func TestTracingPreservesSchemaAndPoolCapabilities(t *testing.T) {
	checkTracedSchema[sqlconnector.Schema](t, model.DataSourceTypePostgres)
	checkTracedSchema[mongo.Schema](t, model.DataSourceTypeMongoDB)
	checkTracedSchema[httpconnector.HTTPSchema](t, model.DataSourceTypeHTTP)
	checkTracedSchema[hubspot.Schema](t, model.DataSourceTypeHubSpot)
	checkTracedSchema[stripe.Schema](t, model.DataSourceTypeStripe)
	stats := sql.DBStats{OpenConnections: 4, InUse: 3, Idle: 1}
	for _, tc := range []struct {
		base Connector
		want sql.DBStats
	}{
		{&fakeRuntimeConnector{stats: stats}, stats},
		{noopTestConnector{}, sql.DBStats{}},
	} {
		wrapped := wrapTracingConnector(tc.base, model.DataSourceTypePostgres)
		provider, ok := wrapped.(interface{ SQLPoolStats() sql.DBStats })
		require.True(t, ok)
		require.Equal(t, tc.want, provider.SQLPoolStats())
	}
}

func TestTracingResultRowsPreferReportedDocumentCount(t *testing.T) {
	docs := &result.MongoDBResult{Documents: []map[string]any{{"name": "fixture"}}}
	require.Equal(t, 1, connectorResultRows(result.NewMongoDBResult(docs, 0, nil)))
	count := 9
	docs.DocumentCount = &count
	require.Equal(t, count, connectorResultRows(result.NewMongoDBResult(docs, 0, nil)))
	require.Equal(t, 3, connectorResultRows(result.NewObjectRowsResult("fixture", &result.ObjectRowsResult{RowCount: 3}, 0, nil)))
	require.Equal(t, 2, connectorResultRows(result.NewS3Result(&result.FileResult{RowCount: 2}, 0, nil)))
	require.Zero(t, connectorResultRows(nil))
	require.Equal(t, int64(-1), connectorResultBytes(nil))
}
