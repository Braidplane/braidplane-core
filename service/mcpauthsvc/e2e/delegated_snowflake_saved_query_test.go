package e2e

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	snowflake "github.com/Braidplane/braidplane-core/connector/sql/snowflake/client"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

func checkDelegatedSnowflakeSavedQueries(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, queries queriessvc.Service,
	queryExecutor *queriessvc.ConnectorExecutor, request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	ctx := t.Context()
	const source = "snowflake-saved"
	const config = `{"account":"synthetic-account","database":"DB","schema":"PUBLIC","warehouse":"WH","role":"READER"}`
	const credentials = `{"auth_type":"password","username":"fixture-user","password":"fixture-snowflake-saved-password"}`
	const statement = `{"type":"snowflake","sql":"SELECT ID FROM DB.PUBLIC.ORDERS WHERE ID >= {{min}} LIMIT 2"}`
	const marker = "qualified-snowflake-row"
	credential, err := stack.Credentials.CreateStaticSecret(ctx, credentialssvc.CreateStaticSecretParams{
		Owner:          credentialssvc.CredentialOwner{OrgSlug: "first", DataSourceSlug: source},
		CredentialType: credentialssvc.StaticCredentialTypeSnowflake, PlaintextJSON: []byte(credentials),
	})
	require.NoError(t, err)
	_, err = db.Exec(ctx, `INSERT INTO data_sources (organization_id,credential_id,name,slug,type,is_active,config)
SELECT 10,id,'Snowflake saved queries',$1,'snowflake',true,$2::jsonb FROM credentials WHERE organization_id=10 AND slug=$3`, source, config, credential.Slug)
	require.NoError(t, err)
	for name, sql := range map[string]string{
		"read":              statement,
		"outside":           `{"type":"snowflake","sql":"SELECT ID FROM OTHER.PUBLIC.ORDERS"}`,
		"external-function": `{"type":"snowflake","sql":"SELECT EXTERNAL_CALLBACK(ID) FROM ORDERS"}`,
	} {
		data, err := json.Marshal(map[string]string{"statement": sql})
		require.NoError(t, err)
		params := &queriessvc.CreateParams{Name: name, Data: data}
		if name == "read" {
			params.Parameters = []*queriessvc.QueryParameter{{Name: "min", DataType: queriessvc.ParameterDataTypeInteger, IsRequired: true}}
		}
		_, err = queries.Create(ctx, "first", source, model.SystemEventActor(), params)
		require.NoError(t, err)
	}
	_, err = db.Exec(ctx, `
INSERT INTO roles (organization_id,name,slug) VALUES (10,'Snowflake saved fixture','snowflake-saved-fixture');
INSERT INTO permissions (resource,action) VALUES ('queries','execute') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
    WHERE r.organization_id=10 AND r.slug='snowflake-saved-fixture' AND p.resource='queries' AND p.action='execute';
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
    SELECT 10, actor.member_id, actor.api_key_id, r.id, 'resource','queries',q.id FROM queries q JOIN data_sources ds ON q.data_source_id=ds.id
    JOIN roles r ON r.organization_id=ds.organization_id AND r.slug='snowflake-saved-fixture'
    CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
    WHERE ds.organization_id=10 AND ds.slug='snowflake-saved';`)
	require.NoError(t, err)

	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	logger := slog.New(slog.DiscardHandler)
	dispatch := make(proposalDispatchFixture, 1)
	broker, err := executionbroker.New(stack.Txm, cipher, dispatch, 10*time.Second, nil, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, broker.Close()) })
	var active connector.NewConnectorFunc
	factory := func(ctx context.Context, dataSource model.DataSourceType, config, credential []byte) (connector.Connector, error) {
		return active(ctx, dataSource, config, credential)
	}
	isolated, err := executionbroker.New(postgres.NewTransactionManager(proposalExecutorPool(t, db)), cipher, dispatch,
		10*time.Second, factory, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, isolated.Close()) })
	pool, err := connector.NewManager(factory, connector.RuntimePoolSettings{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pool.Close()) })
	direct, err := queriessvc.NewLocalConnectorExecutor(pool)
	require.NoError(t, err)
	t.Cleanup(func() { *queryExecutor = nil })

	for _, tc := range []struct {
		name, change, query string
		machine, direct     bool
		status              int
		wantRead            int32
	}{
		{name: "user", status: http.StatusOK, wantRead: 1},
		{name: "machine", machine: true, status: http.StatusOK, wantRead: 1},
		{name: "direct", direct: true, status: http.StatusOK, wantRead: 1},
		{name: "outside saved database", query: "outside", status: http.StatusForbidden},
		{name: "external function", query: "external-function", status: http.StatusForbidden},
		{name: "changed statement", change: "statement", status: http.StatusForbidden},
		{name: "changed configuration", change: "config", status: http.StatusForbidden},
		{name: "changed credential revision", change: "credential", status: http.StatusForbidden},
		{name: "revoked at claim", change: "claim", status: http.StatusForbidden},
		{name: "revoked between calls", change: "follow-up", status: http.StatusForbidden, wantRead: 1},
		{name: "revoked between calls direct", change: "follow-up", direct: true, status: http.StatusForbidden, wantRead: 1},
		{name: "revoked after provider success", change: "result", status: http.StatusForbidden, wantRead: 1},
		{name: "incomplete reply", change: "partial", status: http.StatusUnprocessableEntity, wantRead: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			*queryExecutor = broker
			if tc.direct {
				*queryExecutor = direct
			}
			_, err := db.Exec(ctx, `UPDATE data_sources SET config=$1::jsonb WHERE organization_id=10 AND slug=$2`, config, source)
			require.NoError(t, err)
			token := issueToken(t, tc.machine)
			revoke := func() error {
				_, err := db.Exec(ctx, "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(token))
				return err
			}
			var calls atomic.Int32
			active = func(ctx context.Context, dataSource model.DataSourceType, cfg, creds []byte) (connector.Connector, error) {
				assert.Equal(t, model.DataSourceTypeSnowflake, dataSource)
				assert.JSONEq(t, config, string(cfg))
				assert.JSONEq(t, credentials, string(creds))
				var clientConfig snowflake.Config
				var clientCredentials snowflake.Credentials
				if !assert.NoError(t, json.Unmarshal(cfg, &clientConfig)) || !assert.NoError(t, json.Unmarshal(creds, &clientCredentials)) {
					return nil, xerror.Unexpected().Detail("invalid fixture inputs")
				}
				client, err := snowflake.New(ctx, clientConfig, clientCredentials)
				if err != nil {
					return nil, err
				}
				_ = client.Close()
				fake := testutil.NewFakeSQLConnector()
				fake.ExecuteWithLimitsFn = func(ctx context.Context, raw json.RawMessage, params map[string]types.TypedParam, limits types.ExecutionLimits) (*result.ExecutionResult, error) {
					if err := providercall.Check(ctx); err != nil {
						return nil, err
					}
					calls.Add(1)
					assert.JSONEq(t, statement, string(raw))
					assert.True(t, limits.ReadOnly)
					assert.Zero(t, limits.MaxFileBytes)
					assert.EqualValues(t, 7, params["min"].Value)
					if tc.change == "follow-up" {
						if err := revoke(); err != nil {
							return nil, err
						}
						return nil, providercall.CheckDispatch(ctx)
					}
					if tc.change == "partial" {
						return result.NewSQLResult("snowflake", nil, 0, xerror.Unavailable(xerror.DataSource).Detail("synthetic response ended early")), nil
					}
					if tc.change == "result" {
						if err := revoke(); err != nil {
							return nil, err
						}
					}
					return result.NewSQLResult("snowflake", &result.SQLResult{
						Rows: []map[string]any{{"ID": marker}}, ColumnNames: []string{"ID"}, RowCount: 1,
					}, 0, nil), nil
				}
				return fake, nil
			}
			query, parameters := tc.query, `{}`
			if query == "" {
				query, parameters = "read", `{"parameters":{"min":7}}`
			}
			history := func() int {
				var count int
				require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM query_executions e JOIN queries q ON q.id=e.query_id
JOIN data_sources ds ON ds.id=q.data_source_id WHERE ds.organization_id=10 AND ds.slug=$1`, source).Scan(&count))
				return count
			}
			before := history()
			processed := make(chan error, 1)
			handoff := !tc.direct && tc.query == ""
			if handoff {
				go func() {
					select {
					case id := <-dispatch:
						if err := waitForFixtureExecution(ctx, db, id.String()); err != nil {
							processed <- err
							return
						}
						var kind string
						err := db.QueryRow(ctx, "SELECT kind FROM execution_requests WHERE id=$1", id.String()).Scan(&kind)
						if err == nil {
							assert.Equal(t, "delegated_snowflake_saved_query", kind)
							switch tc.change {
							case "statement":
								_, err = db.Exec(ctx, `UPDATE queries SET data=jsonb_set(data,'{statement}',to_jsonb(replace(data->>'statement','ORDERS','SUBSTITUTED'))),
updated_at=updated_at+interval '1 second' WHERE slug='read' AND data_source_id=(SELECT id FROM data_sources WHERE slug=$1 AND organization_id=10)`, source)
							case "config":
								_, err = db.Exec(ctx, `UPDATE data_sources SET config=config || '{"schema":"SUBSTITUTED"}' WHERE organization_id=10 AND slug=$1`, source)
							case "credential":
								_, err = db.Exec(ctx, `UPDATE credentials SET updated_at=updated_at+interval '1 second' WHERE organization_id=10 AND slug=$1`, credential.Slug)
							case "claim":
								err = revoke()
							}
						}
						if err == nil {
							_, err = isolated.Process(ctx, id)
						}
						processed <- err
					case <-ctx.Done():
						processed <- ctx.Err()
					}
				}()
			}
			response := request(t, http.MethodPost, "/organizations/first/data-sources/"+source+"/queries/"+query+"/execute", token, parameters, tc.status)
			if handoff {
				require.NoError(t, <-processed)
			} else {
				require.Empty(t, dispatch)
			}
			if tc.change == "statement" {
				_, err = db.Exec(ctx, `UPDATE queries SET data=jsonb_set(data,'{statement}',to_jsonb($1::text))
WHERE slug='read' AND data_source_id=(SELECT id FROM data_sources WHERE slug=$2 AND organization_id=10)`, statement, source)
				require.NoError(t, err)
			}
			if tc.status == http.StatusOK {
				require.Contains(t, response, marker)
				require.Equal(t, before+1, history())
			} else {
				require.NotContains(t, response, marker)
				require.Equal(t, before, history())
			}
			require.Equal(t, tc.wantRead, calls.Load())
		})
	}
}
