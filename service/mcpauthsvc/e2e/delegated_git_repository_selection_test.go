package e2e

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/service/executionbroker"
)

func grantRepositorySelectionRead(t *testing.T, ctx context.Context, db *pgxpool.Pool, role string) {
	t.Helper()
	_, err := db.Exec(ctx, "INSERT INTO permissions (resource,action) VALUES ('datasources','read') ON CONFLICT DO NOTHING")
	require.NoError(t, err)
	grant, err := db.Exec(ctx, `
INSERT INTO role_permissions (role_id,permission_id) SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
WHERE r.organization_id=10 AND r.slug=$1 AND (p.resource,p.action)=('datasources','read')
ON CONFLICT DO NOTHING`, role)
	require.NoError(t, err)
	require.EqualValues(t, 1, grant.RowsAffected())
}

func verifyRepositorySelectionProbe(t *testing.T, ctx context.Context, db *pgxpool.Pool, dispatch proposalDispatchFixture, executor *executionbroker.Broker, call func() string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	finished := make(chan error, 1)
	go func() {
		select {
		case id := <-dispatch:
			err := waitForFixtureExecution(ctx, db, id.String())
			if err == nil {
				_, err = executor.Process(ctx, id)
			}
			finished <- err
		case <-ctx.Done():
			finished <- ctx.Err()
		}
	}()
	response := call()
	if response != "" {
		var reply struct {
			JSONRPC string          `json:"jsonrpc"`
			Error   json.RawMessage `json:"error"`
			Result  *struct {
				IsError bool `json:"isError"`
			} `json:"result"`
		}
		require.NoError(t, json.Unmarshal([]byte(response), &reply))
		if reply.JSONRPC != "" {
			require.Empty(t, reply.Error, response)
			require.NotNil(t, reply.Result, response)
			require.False(t, reply.Result.IsError, response)
		}
	}
	require.NoError(t, <-finished)
	return response
}
