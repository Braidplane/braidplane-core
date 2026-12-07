package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/pipelinewebhooksvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	transport "github.com/Braidplane/braidplane-core/transport/http"
)

type observedPostgres struct {
	connector.Connector
	onStatement func(context.Context) error
}

func (c observedPostgres) Execute(ctx context.Context, data json.RawMessage, params map[string]types.TypedParam, limits ...types.ExecutionLimits) (*result.ExecutionResult, error) {
	observed := providercall.WithCheck(ctx, func(callCtx context.Context) error {
		if err := c.onStatement(callCtx); err != nil {
			return err
		}
		return providercall.Check(ctx)
	})
	return c.Connector.Execute(observed, data, params, limits...)
}

func checkDelegatedPostgresSavedQuery(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack,
	queries queriessvc.Service, queryExecutor *queriessvc.ConnectorExecutor,
	queuedExecutor *queriessvc.ConnectorExecutor, pipelines pipelinesvc.Service, webhooks *pipelinewebhooksvc.Service, webhookCipher crypto.CredentialCipher,
	request func(*testing.T, string, string, string, string, int) string,
	server *transport.Server, tokens *mcpauthsvc.TokenService, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	ctx := t.Context()
	const path = "/organizations/first/data-sources/postgres-provider/queries/"
	const marker = "synthetic-postgres-saved-read"
	provider := e2edb.OpenIsolatedPostgresPool(t, "saved read provider")
	_, err := provider.Exec(ctx, "CREATE TABLE saved_read_fixture (value text)")
	require.NoError(t, err)
	_, err = provider.Exec(ctx, "INSERT INTO saved_read_fixture VALUES ($1)", marker)
	require.NoError(t, err)
	info := provider.Config().ConnConfig.Copy()
	info.User = info.Database + "_reader"
	info.Password = "synthetic-postgres-provider-password"
	role := pgx.Identifier{info.User}.Sanitize()
	_, err = provider.Exec(ctx, "CREATE ROLE "+role+" LOGIN PASSWORD 'synthetic-postgres-provider-password'")
	require.NoError(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := provider.Exec(ctx, "DROP OWNED BY "+role)
		require.NoError(t, err)
		_, err = provider.Exec(ctx, "DROP ROLE "+role)
		require.NoError(t, err)
	})
	_, err = provider.Exec(ctx, "GRANT SELECT ON saved_read_fixture TO "+role)
	require.NoError(t, err)
	config, err := json.Marshal(map[string]any{
		"host": info.Host, "port": info.Port, "database": info.Database,
		"ssl_mode": "disable", "allow_private_hosts": true,
	})
	require.NoError(t, err)
	source, err := datasourcessvc.New(stack.Txm, stack.Repo, stack.SchemaRepo, nil, stack.Credentials,
		datasourcessvc.NewNoopGitHubAppManager(), datasourcessvc.NewNoopGitLabWebhookManager(), stack.Admission,
		nil, eventtest.NewProducer(nil), datasourcee2e.SchemaImportProducerStub{}, datasourcessvc.ServiceConfig{
			CustomerConfigPolicy: datasourcessvc.CustomerConfigPolicy{AllowPrivateDataSourceHosts: true, AllowPlaintextConnectors: true},
			ConnectionTestExecutor: datasourcee2e.ConnectionTestExecutorFunc(func(context.Context, datasourcessvc.ConnectionTestRequest) error {
				return nil
			}),
		})
	require.NoError(t, err)
	_, err = source.Create(ctx, "first", model.SystemEventActor(), &datasourcessvc.CreateParams{
		Name: "Postgres Provider", Slug: "postgres-provider", Type: model.DataSourceTypePostgres, ConfigJSON: config,
		Credentials: map[string]any{"username": info.User, "password": info.Password},
	})
	require.NoError(t, err)
	for name, sql := range map[string]string{
		"read":  "SELECT value FROM saved_read_fixture",
		"write": "DELETE FROM saved_read_fixture",
	} {
		statement, err := json.Marshal(map[string]string{"type": "postgres", "sql": sql})
		require.NoError(t, err)
		data, err := json.Marshal(map[string]string{"statement": string(statement)})
		require.NoError(t, err)
		_, err = queries.Create(ctx, "first", "postgres-provider", model.SystemEventActor(), &queriessvc.CreateParams{Name: name, Data: data})
		require.NoError(t, err)
	}
	_, err = db.Exec(ctx, `
INSERT INTO roles (organization_id,name,slug) VALUES (10,'PostgreSQL provider fixture','postgres-provider-fixture');
INSERT INTO permissions (resource,action) VALUES ('queries','execute') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
	WHERE r.organization_id=10 AND r.slug='postgres-provider-fixture' AND (p.resource,p.action)=('queries','execute');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
	SELECT 10, actor.member_id, actor.api_key_id, r.id, 'resource','queries', q.id
	FROM queries q JOIN data_sources ds ON q.data_source_id=ds.id
	JOIN roles r ON r.organization_id=ds.organization_id AND r.slug='postgres-provider-fixture'
	CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
	WHERE ds.organization_id=10 AND ds.slug='postgres-provider';`)
	require.NoError(t, err)
	logger := slog.New(slog.DiscardHandler)
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	dispatch := make(proposalDispatchFixture, 1)
	broker, err := executionbroker.New(stack.Txm, cipher, dispatch, 10*time.Second, nil, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	*queryExecutor = broker
	t.Cleanup(func() { *queryExecutor = nil })
	writer := issueToken(t, false)
	request(t, http.MethodPost, path+"write/execute", writer, "{}", http.StatusForbidden)
	call := newMCPFixtureCall(t, server, tokens)
	requireMCPErrorCode(t, call(writer, "execute_query", `{"path":{"ds_slug":"postgres-provider","query_slug":"write"},"body":{"parameters":{}}}`, http.StatusOK), "AUTH_FORBIDDEN")

	executorDB := proposalExecutorPool(t, db)
	history := func(t *testing.T) int {
		t.Helper()
		var count int
		require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM query_executions e
			JOIN queries q ON q.id=e.query_id JOIN data_sources ds ON ds.id=q.data_source_id
			WHERE ds.organization_id=10 AND ds.slug='postgres-provider' AND q.slug='read'`).Scan(&count))
		return count
	}
	for _, tc := range []struct {
		name, version           string
		machine, revoke, revise bool
	}{
		{name: "user read"},
		{name: "machine read", machine: true},
		{name: "modern MCP user read", version: "2026-07-28"},
		{name: "legacy MCP machine read", version: "2025-11-25", machine: true},
		{name: "modern MCP grant loss after transaction begins", version: "2026-07-28", revoke: true},
		{name: "grant expires after transaction begins", revoke: true},
		{name: "saved query revised after handoff", machine: true, revise: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			token := issueToken(t, tc.machine)
			var calls atomic.Int32
			var sawReadOnly atomic.Bool
			isolated, err := executionbroker.New(postgres.NewTransactionManager(executorDB), cipher, dispatch, 10*time.Second,
				func(ctx context.Context, kind model.DataSourceType, config, credentials []byte) (connector.Connector, error) {
					conn, err := connector.NewConnector(transportsecurity.WithPlaintext(ctx), kind, config, credentials)
					if err != nil {
						return nil, err
					}
					return observedPostgres{Connector: conn, onStatement: func(callCtx context.Context) error {
						if calls.Add(1) != 2 || !tc.revoke {
							return nil
						}
						var open bool
						err := provider.QueryRow(callCtx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE datname=current_database()
							AND state='idle in transaction' AND query='begin read only')`).Scan(&open)
						if err != nil {
							return xerror.Wrapf("observe read-only transaction: %w", err)
						}
						sawReadOnly.Store(open)
						_, err = db.Exec(callCtx, "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(token))
						return err
					}}, nil
				}, logger, testutil.FakeOperationAdmission{})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, isolated.Close()) })
			done := make(chan error, 1)
			go func() {
				select {
				case id := <-dispatch:
					if err := waitForFixtureExecution(ctx, db, id.String()); err != nil {
						done <- err
						return
					}
					var kind string
					err := db.QueryRow(ctx, "SELECT kind FROM execution_requests WHERE id=$1", id).Scan(&kind)
					if err == nil && kind != "delegated_postgres_saved_query" {
						err = fmt.Errorf("unexpected request kind %s", kind)
					}
					if err == nil && tc.revise {
						_, err = db.Exec(ctx, `UPDATE queries SET updated_at=clock_timestamp() WHERE slug='read' AND data_source_id=(
							SELECT id FROM data_sources WHERE organization_id=10 AND slug='postgres-provider')`)
					}
					if err == nil {
						_, err = isolated.Process(ctx, id)
					}
					done <- err
				case <-ctx.Done():
					done <- ctx.Err()
				}
			}()
			before := history(t)
			status := http.StatusOK
			if tc.revoke || tc.revise {
				status = http.StatusForbidden
			}
			var body string
			if tc.version == "" {
				body = request(t, http.MethodPost, path+"read/execute", token, "{}", status)
			} else {
				call := newMCPFixtureCallForVersion(t, server, tokens, tc.version)
				body = call(token, "execute_query", `{"path":{"ds_slug":"postgres-provider","query_slug":"read"},"body":{"parameters":{}}}`, http.StatusOK)
				if status == http.StatusOK {
					body = mcpStructuredResult(t, body)
				} else {
					requireMCPErrorCode(t, body, "AUTH_FORBIDDEN")
				}
			}
			require.NoError(t, <-done)
			if status == http.StatusOK {
				require.Contains(t, body, marker)
				require.Equal(t, before+1, history(t))
			} else {
				require.NotContains(t, body, marker)
				require.Equal(t, before, history(t))
			}
			switch {
			case tc.revise:
				require.Zero(t, calls.Load())
			case tc.revoke:
				require.EqualValues(t, 2, calls.Load())
			default:
				require.EqualValues(t, 4, calls.Load())
			}
			require.Equal(t, tc.revoke, sawReadOnly.Load())
		})
	}
	t.Run("queued pipeline reads", func(t *testing.T) {
		checkQueuedSQLReads(t, db, stack, executorDB, queuedPostgresSource(info), queuedExecutor, pipelines, webhooks, webhookCipher, request, issueToken)
	})
	t.Run("queued PostgreSQL sink", func(t *testing.T) {
		checkQueuedPostgresSink(t, db, provider, executorDB, stack, info, config, queuedExecutor, pipelines, webhooks, webhookCipher, request, issueToken)
	})
}
