package e2e

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	sqlconnector "github.com/Braidplane/braidplane-core/connector/sql"
	snowflake "github.com/Braidplane/braidplane-core/connector/sql/snowflake/client"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	"github.com/Braidplane/braidplane-core/service/worker/producer"
)

func checkDelegatedSnowflakeSchema(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, schemaJobs producer.DataSourceSchemaImportProducer,
	request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	ctx := t.Context()
	const config = `{"account":"synthetic-account","schema":"PUBLIC","database":"DB","warehouse":"WH","role":"FIXTURE"}`
	const credentials = `{"auth_type":"password","username":"synthetic-user","password":"synthetic-snowflake-password"}`
	const source = "snowflake-schema"
	credential, err := stack.Credentials.CreateStaticSecret(ctx, credentialssvc.CreateStaticSecretParams{
		Owner:          credentialssvc.CredentialOwner{OrgSlug: "first", DataSourceSlug: source},
		CredentialType: credentialssvc.StaticCredentialTypeSnowflake, PlaintextJSON: []byte(credentials),
	})
	require.NoError(t, err)
	_, err = db.Exec(ctx, `INSERT INTO data_sources (organization_id,credential_id,name,slug,type,is_active,config)
SELECT 10,id,'Snowflake schema',$1,'snowflake',true,$2::jsonb FROM credentials WHERE organization_id=10 AND slug=$3`, source, config, credential.Slug)
	require.NoError(t, err)
	_, err = db.Exec(ctx, `
INSERT INTO roles (organization_id,name,slug) VALUES (10,'Snowflake schema fixture','snowflake-schema-fixture');
INSERT INTO permissions (resource,action) VALUES ('datasources','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
    WHERE r.organization_id=10 AND r.slug='snowflake-schema-fixture' AND p.resource='datasources' AND p.action='update';
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
    SELECT 10, actor.member_id, actor.api_key_id, r.id, 'resource','datasources',ds.id FROM data_sources ds
    JOIN roles r ON r.organization_id=ds.organization_id AND r.slug='snowflake-schema-fixture'
    CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
    WHERE ds.organization_id=10 AND ds.slug='snowflake-schema';`)
	require.NoError(t, err)

	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	logger := slog.New(slog.DiscardHandler)
	dispatch := make(proposalDispatchFixture, 1)
	broker, err := executionbroker.New(stack.Txm, cipher, dispatch, 10*time.Second, nil, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	var activeFactory connector.NewConnectorFunc
	executor, err := executionbroker.New(postgres.NewTransactionManager(proposalExecutorPool(t, db)), cipher, dispatch,
		10*time.Second, func(ctx context.Context, dataSource model.DataSourceType, config, credential []byte) (connector.Connector, error) {
			return activeFactory(ctx, dataSource, config, credential)
		}, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, executor.Close()) })
	service, err := datasourcessvc.New(stack.Txm, stack.Repo, stack.SchemaRepo, nil, stack.Credentials,
		datasourcessvc.NewNoopGitHubAppManager(), datasourcessvc.NewNoopGitLabWebhookManager(), stack.Admission,
		nil, eventtest.NewProducer(nil), schemaJobs, datasourcessvc.ServiceConfig{SchemaIntrospectionExecutor: broker})
	require.NoError(t, err)
	worker := consumer.NewDataSourceSchemaImportWorker(service, logger)

	for _, tc := range []struct {
		name, change string
		machine      bool
		wantRead     int
	}{
		{name: "user", wantRead: 1},
		{name: "machine", machine: true, wantRead: 1},
		{name: "configuration changed", change: "config"},
		{name: "credential changed", change: "credential"},
		{name: "access expired before claim", change: "access"},
		{name: "access expired between provider requests", change: "follow-up", wantRead: 1},
		{name: "incomplete catalog", change: "incomplete", wantRead: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			_, err := db.Exec(ctx, `UPDATE data_sources SET config=$1::jsonb WHERE organization_id=10 AND slug=$2`, config, source)
			require.NoError(t, err)
			token := issueToken(t, tc.machine)
			revoke := func() {
				_, err := db.Exec(ctx, "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(token))
				require.NoError(t, err)
			}
			read := 0
			activeFactory = func(callCtx context.Context, dataSource model.DataSourceType, cfg, creds []byte) (connector.Connector, error) {
				require.Equal(t, model.DataSourceTypeSnowflake, dataSource)
				require.JSONEq(t, config, string(cfg))
				require.JSONEq(t, credentials, string(creds))
				// Exercise construction with the actual schema-scoped runtime context.
				var clientConfig snowflake.Config
				require.NoError(t, json.Unmarshal(cfg, &clientConfig))
				var clientCredentials snowflake.Credentials
				require.NoError(t, json.Unmarshal(creds, &clientCredentials))
				client, err := snowflake.New(callCtx, clientConfig, clientCredentials)
				require.NoError(t, err)
				require.NoError(t, client.Close())
				fake := testutil.NewFakeSQLConnector()
				fake.IntrospectSchemaFn = func(ctx context.Context) (*sqlconnector.Schema, error) {
					require.NoError(t, providercall.Check(ctx))
					read++
					switch tc.change {
					case "follow-up":
						revoke()
						return nil, providercall.CheckDispatch(ctx)
					case "incomplete":
						return nil, xerror.Unavailable(xerror.DataSource).Detail("synthetic catalog response ended early")
					default:
						return &sqlconnector.Schema{Tables: []sqlconnector.Table{{
							Name: "PUBLIC.ORDERS", Columns: []sqlconnector.Column{{Name: "FIXTURE_ID", Type: "NUMBER"}},
						}}}, nil
					}
				}
				return fake, nil
			}
			cache := func() (string, string) {
				var data, status string
				require.NoError(t, db.QueryRow(ctx, `SELECT coalesce(sm.schema_data::text,''), ds.schema_import_status
FROM data_sources ds LEFT JOIN schema_metadata sm ON sm.data_source_id=ds.id WHERE ds.organization_id=10 AND ds.slug=$1`, source).Scan(&data, &status))
				return data, status
			}
			before, _ := cache()
			request(t, http.MethodPost, "/organizations/first/data-sources/"+source+"/schema", token, "", http.StatusAccepted)
			job := &river.Job[jobs.DataSourceSchemaImportArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
			require.NoError(t, db.QueryRow(ctx, `SELECT j.id,j.args,j.queue FROM river_job j JOIN data_sources d ON j.args->>'attempt_id'=d.schema_import_attempt_id
WHERE j.kind='data_source_schema_import' AND d.organization_id=10 AND d.slug=$1`, source).Scan(&job.ID, &job.EncodedArgs, &job.Queue))
			require.Equal(t, jobs.DelegatedDataSourceSchemaImportQueue, job.Queue)
			require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
			require.True(t, job.Args.Delegated && job.Args.Provider != nil && job.Args.Provider.Snowflake)
			require.NotContains(t, string(job.EncodedArgs), "synthetic-snowflake-password")

			done := make(chan error, 1)
			go func() { done <- worker.Work(ctx, job) }()
			select {
			case id := <-dispatch:
				require.NoError(t, waitForFixtureExecution(ctx, db, id.String()))
				var kind string
				require.NoError(t, db.QueryRow(ctx, "SELECT kind FROM execution_requests WHERE id=$1", id.String()).Scan(&kind))
				require.Equal(t, "delegated_snowflake_schema_introspection", kind)
				switch tc.change {
				case "config":
					_, err = db.Exec(ctx, `UPDATE data_sources SET config=config || '{"schema":"SUBSTITUTED"}' WHERE organization_id=10 AND slug=$1`, source)
				case "credential":
					_, err = db.Exec(ctx, `UPDATE credentials SET updated_at=updated_at+interval '1 second' WHERE organization_id=10 AND slug=$1`, credential.Slug)
				case "access":
					revoke()
				}
				require.NoError(t, err)
				_, err = executor.Process(ctx, id)
				require.NoError(t, err)
			case err := <-done:
				t.Fatalf("schema worker finished before isolated dispatch: %v", err)
			case <-ctx.Done():
				t.Fatal("schema worker did not dispatch")
			}
			workErr := <-done
			after, status := cache()
			require.Equal(t, tc.wantRead, read)
			switch tc.change {
			case "":
				require.NoError(t, workErr)
				require.Equal(t, "ready", status)
				require.Contains(t, after, "FIXTURE_ID")
			case "incomplete":
				require.NoError(t, workErr)
				require.Equal(t, "failed", status)
				require.Equal(t, before, after)
			default:
				require.ErrorIs(t, workErr, authorization.ErrQueuedAuthorityLost)
				require.Equal(t, "failed", status)
				require.Equal(t, before, after)
			}
		})
	}
}
