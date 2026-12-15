package e2e

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/clock"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/fakes"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/queries"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/Braidplane/braidplane-core/service/workflowapproval"
	"github.com/stretchr/testify/require"
)

type syntheticCredentials struct{ credentialssvc.Service }

func (syntheticCredentials) ResolveRuntimeCredential(context.Context, credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
	return credentialssvc.RuntimeCredential{PlaintextJSON: json.RawMessage(`{}`)}, nil
}

type syntheticRead struct{ calls int }

func (s *syntheticRead) ExecuteConnector(_ context.Context, req queriessvc.ConnectorExecutionRequest) (*result.ExecutionResult, error) {
	s.calls++
	rows := []map[string]any{{"total": 42}}
	if req.DataSourceType == model.DataSourceTypeBigQuery {
		return result.NewSQLResult("bigquery", &result.SQLResult{Rows: rows, RowCount: 1, ColumnNames: []string{"total"}}, 0, nil), nil
	}
	return result.NewObjectRowsResult("google_workspace", &result.ObjectRowsResult{ObjectType: "spreadsheet", Operation: "read", Rows: rows, ColumnNames: []string{"total"}}, 0, nil), nil
}

// Exercise the normal snapshot and history services. Only provider I/O,
// credentials and the event queue use synthetic adapters.
func verifyApprovedSnapshot(t *testing.T, ctx, bound context.Context, txm postgres.TransactionManager, target workflowapproval.Target, provider model.DataSourceType) {
	t.Helper()
	ds := &fakes.DataSourceService{FindBySlugFn: func(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.DataSource, error) {
		return &datasourcessvc.DataSource{Slug: "sheet", Type: provider, IsActive: true, Config: json.RawMessage(`{}`)}, nil
	}}
	executor := &syntheticRead{}
	svc, err := queriessvc.NewWithExecutionLimits(txm, queries.New(), ds, executor, syntheticCredentials{}, clock.New(), queriessvc.ExecutionLimits{
		MaxFileBytes: 1 << 20, QueryTimeout: time.Minute, ConnectorTimeout: time.Minute, MaxResultRows: 100, MaxResponseBytes: 1 << 20, ConnectorConcurrencyPerDataSource: 1, HTTPTimeout: time.Second, HTTPMaxRedirects: 1, HTTPMaxRequestBytes: 1 << 20, HTTPMaxResponseBytes: 1 << 20, HTTPRetryAttempts: 1, HTTPRetryBackoff: time.Second,
	}, eventtest.NewProducer(nil))
	require.NoError(t, err)
	snap, err := postgres.InRead(ctx, txm, func(ctx context.Context, tx postgres.DBTX) (*queries.OperationSnapshot, error) {
		return queries.New().FindSnapshot(ctx, tx, target.Org, "sheet", "report")
	})
	require.NoError(t, err)
	_, _, err = svc.ExecuteSnapshot(bound, target.Org, "sheet", contractplan.OperationContent{Data: snap.Data}, nil, nil)
	require.NoError(t, err)
	require.Equal(t, 1, executor.calls)
	read := func(ctx context.Context) (int, error) {
		list, err := svc.ListExecutions(ctx, target.Org, "sheet", "report", model.ListRequest{Limit: 10, Order: "desc"})
		return len(list.Items), err
	}
	n, err := read(ctx)
	require.NoError(t, err)
	require.Zero(t, n)
	key, err := workflowapproval.Open(ctx, txm, target, authorization.Input{OrgSlug: &target.Org, Source: authorization.SourceAPIKey, APIKeySlug: "machine"})
	require.NoError(t, err)
	err = key.Service.QueryHistory(ctx, target.Org, target.Key(), "sheet", "report", key.Authority.Caller(), func(ctx context.Context) error {
		count, err := read(ctx)
		require.Equal(t, 1, count)
		return err
	})
	require.NoError(t, err)
}
