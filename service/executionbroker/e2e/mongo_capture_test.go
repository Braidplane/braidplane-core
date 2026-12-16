package e2e

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/connector/mongo"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

// The broker transports opaque cursor values. The MongoDB adapter owns BSON validation.
func TestMongoCaptureAcrossWorkers(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	pool := e2edb.OpenIsolatedPostgresPool(t, "MongoDB capture broker")
	ctx := t.Context()
	var revision time.Time
	require.NoError(t, pool.QueryRow(ctx, `WITH org AS (INSERT INTO organizations(slug,name) VALUES ('capture','Capture') RETURNING id),
 cred AS (INSERT INTO credentials(organization_id,slug,kind,credential_type,status,encrypted_payload)
 SELECT id,'secret','static_secret','mongodb','active','\x01' FROM org RETURNING id,organization_id,updated_at),
 source AS (INSERT INTO data_sources(organization_id,credential_id,slug,name,type,config,is_active,read_only)
 SELECT organization_id,id,'orders','Orders','mongodb','{}',true,true FROM cred)
 SELECT updated_at FROM cred`).Scan(&revision))
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	broker := func(factory connector.NewConnectorFunc) *executionbroker.Broker {
		b, err := executionbroker.New(postgres.NewTransactionManager(pool), cipher, executionbroker.NewPollerDispatcher(), 10*time.Second, factory, nil, testutil.FakeOperationAdmission{})
		require.NoError(t, err)
		return b
	}
	api := broker(nil)
	defer func() { require.NoError(t, api.Close()) }()
	request := queriessvc.ConnectorExecutionRequest{
		OrganizationSlug: "capture", DataSourceSlug: "orders", DataSourceType: model.DataSourceTypeMongoDB,
		ConfigJSON: []byte("{}"), CredentialsJSON: []byte("{}"), ConfigVersion: "synthetic", CredentialVersion: credentialssvc.RuntimeCredentialVersion("secret", revision),
		StatementJSON:    json.RawMessage(`{"type":"mongodb","operation":"collection_changes","collection":"items"}`),
		Limits:           types.ExecutionLimits{ReadOnly: true, MaxResultRows: 3, MaxResponseBytes: 2048},
		ConcurrencyLimit: 1, ConcurrencyQueueLimit: 1, ConcurrencyQueueTimeout: 5 * time.Second,
	}
	const cursor = "private-cursor"
	type reply struct {
		out *result.ExecutionResult
		err error
	}
	run := func(window mongo.CaptureWindow, expired bool) reply {
		t.Helper()
		done := make(chan reply, 1)
		go func() {
			out, err := api.ExecuteConnector(mongo.WithCaptureWindow(ctx, window), request)
			done <- reply{out, err}
		}()
		var pending string
		require.Eventually(t, func() bool {
			return pool.QueryRow(ctx, "SELECT id::text FROM execution_requests WHERE state='pending'").Scan(&pending) == nil
		}, 5*time.Second, 10*time.Millisecond)
		id, err := uuid.FromString(pending)
		require.NoError(t, err)
		var received *mongo.CaptureWindow
		worker := broker(func(context.Context, model.DataSourceType, []byte, []byte) (connector.Connector, error) {
			return &testutil.FakeSQLConnector{ExecuteFn: func(ctx context.Context, _ json.RawMessage, _ map[string]types.TypedParam) (*result.ExecutionResult, error) {
				received = mongo.CaptureWindowFromContext(ctx)
				if expired {
					err := xerror.SourceQueryInvalid().Detail(cursor).WithPublicDetail("Start a new snapshot.")
					return result.NewMongoDBResult(nil, 0, err), nil
				}
				return result.NewMongoDBResult(&result.MongoDBResult{OperationType: mongo.CollectionChangesOperation, ChangeCursor: cursor, Documents: []map[string]any{}, DocumentCount: new(int)}, 0, nil), nil
			}}, nil
		})
		defer func() { require.NoError(t, worker.Close()) }()
		_, err = worker.Process(ctx, id)
		require.NoError(t, err)
		require.Equal(t, &window, received)
		return <-done
	}
	first := run(mongo.CaptureWindow{}, false)
	require.NoError(t, first.err)
	data, ok := first.out.MongoDB()
	require.True(t, ok)
	require.Equal(t, cursor, data.ChangeCursor)
	require.Equal(t, []map[string]any{}, data.Documents)
	public, err := json.Marshal(first.out)
	require.NoError(t, err)
	require.NotContains(t, string(public), cursor)
	bound, err := json.Marshal(map[string]string{"cursor": data.ChangeCursor})
	require.NoError(t, err)
	failed := run(mongo.CaptureWindow{Lower: string(bound)}, true)
	require.ErrorIs(t, failed.err, xerror.SourceQueryInvalid())
	require.Nil(t, failed.out)
	require.NotContains(t, failed.err.Error(), cursor)
	require.Equal(t, "Start a new snapshot.", xerror.PublicDetail(failed.err))
}
