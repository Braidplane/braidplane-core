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

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	sqlconnector "github.com/Braidplane/braidplane-core/connector/sql"
	"github.com/Braidplane/braidplane-core/connector/sql/mysql"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/depsports"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/pipelinewebhooksvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	"github.com/Braidplane/braidplane-core/service/worker/producer"
)

type observedMySQL struct {
	*mysql.Connector
	onDispatch func(context.Context) error
}

func (c observedMySQL) IntrospectSchema(ctx context.Context) (*sqlconnector.Schema, error) {
	return c.Connector.IntrospectSchema(c.observe(ctx))
}

func (c observedMySQL) Execute(ctx context.Context, data json.RawMessage, params map[string]types.TypedParam, limits ...types.ExecutionLimits) (*result.ExecutionResult, error) {
	return c.Connector.Execute(c.observe(ctx), data, params, limits...)
}

func (c observedMySQL) observe(ctx context.Context) context.Context {
	return providercall.WithCheck(ctx, func(callCtx context.Context) error {
		if err := c.onDispatch(callCtx); err != nil {
			return err
		}
		return providercall.Check(ctx)
	})
}

func checkDelegatedMySQLProvider(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack,
	schemaJobs producer.DataSourceSchemaImportProducer, queries queriessvc.Service, queryExecutor *queriessvc.ConnectorExecutor,
	queuedExecutor *queriessvc.ConnectorExecutor, pipelines pipelinesvc.Service, webhooks *pipelinewebhooksvc.Service, webhookCipher crypto.CredentialCipher,
	request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	ctx := t.Context()
	const sourcePath = "/organizations/first/data-sources/mysql-provider"
	const marker = "synthetic-mysql-result"
	logger := slog.New(slog.DiscardHandler)
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	dispatch := make(proposalDispatchFixture, 1)
	broker, err := executionbroker.New(stack.Txm, cipher, dispatch, 10*time.Second, nil, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	*queryExecutor = broker
	t.Cleanup(func() { *queryExecutor = nil })
	service, err := datasourcessvc.New(stack.Txm, stack.Repo, stack.SchemaRepo, nil, stack.Credentials,
		datasourcessvc.NewNoopGitHubAppManager(), datasourcessvc.NewNoopGitLabWebhookManager(), stack.Admission,
		nil, eventtest.NewProducer(nil), schemaJobs, datasourcessvc.ServiceConfig{
			SchemaIntrospectionExecutor: broker,
			CustomerConfigPolicy:        datasourcessvc.CustomerConfigPolicy{AllowPrivateDataSourceHosts: true},
			ConnectionTestExecutor: datasourcee2e.ConnectionTestExecutorFunc(func(context.Context, datasourcessvc.ConnectionTestRequest) error {
				return nil
			}),
		})
	require.NoError(t, err)
	config, err := json.Marshal(map[string]any{
		"host": "127.0.0.1", "port": depsports.MySQLConnectorPort(), "database": "braidplane", "allow_private_hosts": true,
	})
	require.NoError(t, err)
	_, err = service.Create(ctx, "first", model.SystemEventActor(), &datasourcessvc.CreateParams{
		Name: "MySQL Provider", Slug: "mysql-provider", Type: model.DataSourceTypeMySQL, ConfigJSON: config,
		Credentials: map[string]any{"username": "braidplane", "password": "braidplanepass"},
	})
	require.NoError(t, err)
	for name, sql := range map[string]string{
		"read":  "SELECT '" + marker + "' AS marker",
		"write": "DELETE FROM users WHERE id < 0",
	} {
		statement, err := json.Marshal(map[string]string{"type": "mysql", "sql": sql})
		require.NoError(t, err)
		data, err := json.Marshal(map[string]string{"statement": string(statement)})
		require.NoError(t, err)
		_, err = queries.Create(ctx, "first", "mysql-provider", model.SystemEventActor(), &queriessvc.CreateParams{Name: name, Data: data})
		require.NoError(t, err)
	}
	_, err = db.Exec(ctx, `
INSERT INTO roles (organization_id,name,slug) VALUES (10,'MySQL provider fixture','mysql-provider-fixture');
INSERT INTO permissions (resource,action) VALUES ('datasources','update'),('queries','execute') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
	WHERE r.organization_id=10 AND r.slug='mysql-provider-fixture' AND (p.resource,p.action) IN (('datasources','update'),('queries','execute'));
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
	SELECT 10, actor.member_id, actor.api_key_id, r.id, 'resource','datasources', ds.id
	FROM data_sources ds JOIN roles r ON r.organization_id=ds.organization_id AND r.slug='mysql-provider-fixture'
	CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
	WHERE ds.organization_id=10 AND ds.slug='mysql-provider';
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
	SELECT 10, actor.member_id, actor.api_key_id, r.id, 'resource','queries', q.id
	FROM queries q JOIN data_sources ds ON q.data_source_id=ds.id
	JOIN roles r ON r.organization_id=ds.organization_id AND r.slug='mysql-provider-fixture'
	CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
	WHERE ds.organization_id=10 AND ds.slug='mysql-provider';`)
	require.NoError(t, err)
	request(t, http.MethodPost, sourcePath+"/queries/write/execute", issueToken(t, false), "{}", http.StatusForbidden)

	executorDB := proposalExecutorPool(t, db)
	worker := consumer.NewDataSourceSchemaImportWorker(service, logger)
	for _, tc := range []struct {
		name                    string
		schema, machine, revoke bool
		rotate                  bool
	}{
		{name: "schema-refresh", schema: true, machine: true},
		{name: "schema-refused-between-catalog-queries", schema: true, revoke: true},
		{name: "saved-read"},
		{name: "saved-read-refused-after-read-only-begin", machine: true, revoke: true},
		{name: "saved-read-credential-rotated-before-dispatch", rotate: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			token := issueToken(t, tc.machine)
			var calls atomic.Int32
			isolated, err := executionbroker.New(postgres.NewTransactionManager(executorDB), cipher, dispatch, 10*time.Second,
				func(ctx context.Context, kind model.DataSourceType, config, credentials []byte) (connector.Connector, error) {
					conn, err := connector.NewConnector(transportsecurity.WithPlaintext(ctx), kind, config, credentials)
					if err != nil {
						return nil, err
					}
					mysqlConn, ok := conn.(*mysql.Connector)
					if !ok {
						_ = conn.Close()
						return nil, fmt.Errorf("unexpected fixture connector %T", conn)
					}
					return observedMySQL{Connector: mysqlConn, onDispatch: func(callCtx context.Context) error {
						if calls.Add(1) == 2 && tc.revoke {
							_, err := db.Exec(callCtx, "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(token))
							return err
						}
						return nil
					}}, nil
				}, logger, testutil.FakeOperationAdmission{})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, isolated.Close()) })
			expectedKind := "delegated_mysql_saved_query"
			if tc.schema {
				expectedKind = "delegated_mysql_schema_introspection"
			}
			process := make(chan error, 1)
			go func() {
				select {
				case id := <-dispatch:
					if err := waitForFixtureExecution(ctx, db, id.String()); err != nil {
						process <- err
						return
					}
					var kind string
					err := db.QueryRow(ctx, "SELECT kind FROM execution_requests WHERE id=$1", id).Scan(&kind)
					if err == nil && kind != expectedKind {
						err = fmt.Errorf("expected %s, got %s", expectedKind, kind)
					}
					if err == nil && tc.rotate {
						_, err = db.Exec(ctx, `UPDATE credentials SET updated_at=clock_timestamp() WHERE id=(
							SELECT credential_id FROM data_sources WHERE organization_id=10 AND slug='mysql-provider')`)
					}
					if err == nil {
						_, err = isolated.Process(ctx, id)
					}
					process <- err
				case <-ctx.Done():
					process <- ctx.Err()
				}
			}()
			if tc.schema {
				cache := func() (string, string) {
					t.Helper()
					var data, status string
					require.NoError(t, db.QueryRow(ctx, `SELECT coalesce(sm.schema_data::text,''), ds.schema_import_status
						FROM data_sources ds LEFT JOIN schema_metadata sm ON sm.data_source_id=ds.id
						WHERE ds.organization_id=10 AND ds.slug='mysql-provider'`).Scan(&data, &status))
					return data, status
				}
				before, _ := cache()
				request(t, http.MethodPost, sourcePath+"/schema", token, "", http.StatusAccepted)
				job := &river.Job[jobs.DataSourceSchemaImportArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
				require.NoError(t, db.QueryRow(ctx, `SELECT j.id,j.args,j.queue FROM river_job j JOIN data_sources d ON j.args->>'attempt_id'=d.schema_import_attempt_id
					WHERE j.kind='data_source_schema_import' AND d.organization_id=10 AND d.slug='mysql-provider'`).Scan(&job.ID, &job.EncodedArgs, &job.Queue))
				require.Equal(t, jobs.DelegatedDataSourceSchemaImportQueue, job.Queue)
				require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
				require.True(t, job.Args.Delegated && job.Args.Provider != nil && job.Args.Provider.MySQL)
				require.NotContains(t, string(job.EncodedArgs), "braidplanepass")
				err := worker.Work(ctx, job)
				after, status := cache()
				if tc.revoke {
					require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
					require.Equal(t, "failed", status)
					require.Equal(t, before, after)
				} else {
					require.NoError(t, err)
					require.Equal(t, "ready", status)
					require.Contains(t, after, "order_items")
				}
			} else {
				history := func() int {
					t.Helper()
					var count int
					require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM query_executions e
						JOIN queries q ON q.id=e.query_id JOIN data_sources ds ON ds.id=q.data_source_id
						WHERE ds.organization_id=10 AND ds.slug='mysql-provider' AND q.slug='read'`).Scan(&count))
					return count
				}
				before := history()
				status := http.StatusOK
				if tc.revoke || tc.rotate {
					status = http.StatusForbidden
				}
				got := request(t, http.MethodPost, sourcePath+"/queries/read/execute", token, "{}", status)
				if status == http.StatusOK {
					require.Contains(t, got, marker)
					require.Equal(t, before+1, history())
				} else {
					require.NotContains(t, got, marker)
					require.Equal(t, before, history())
				}
				require.NotContains(t, got, "braidplanepass")
			}
			require.NoError(t, <-process)
			switch {
			case tc.rotate:
				require.Zero(t, calls.Load())
			case tc.revoke:
				require.EqualValues(t, 2, calls.Load())
			default:
				require.GreaterOrEqual(t, calls.Load(), int32(2))
			}
		})
	}
	t.Run("queued pipeline reads", func(t *testing.T) {
		checkQueuedSQLReads(t, db, stack, executorDB, queuedMySQLSource(), queuedExecutor, pipelines, webhooks, webhookCipher, request, issueToken)
	})
	t.Run("queued MySQL sink", func(t *testing.T) {
		fixture := newQueuedMySQLSinkFixture(t, config)
		checkQueuedSQLSink(t, db, executorDB, stack, fixture, queuedExecutor, pipelines, webhooks, webhookCipher, request, issueToken)
	})
}
