package e2e

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	sqlconnector "github.com/Braidplane/braidplane-core/connector/sql"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/postgres/retention"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

type discoveryProvider struct {
	dataSourceOAuthProviderStub
	exchangeErr error
}

func (p *discoveryProvider) ExchangeCode(context.Context, credentialssvc.ExchangeCodeParams) (credentialssvc.OAuthTokenSet, error) {
	if p.exchangeErr != nil {
		return credentialssvc.OAuthTokenSet{}, p.exchangeErr
	}
	return p.exchange, nil
}

func (p *discoveryProvider) OAuthScopePlan() credentialssvc.OAuthScopePlan {
	return credentialssvc.OAuthScopePlan{Required: p.exchange.Scopes}
}

func TestBigQueryDiscovery(t *testing.T) {
	if testing.Short() {
		t.Skip("requires PostgreSQL")
	}
	ctx := t.Context()
	db := e2edb.OpenPostgresPool(t, "BigQuery discovery")
	org := datasourcee2e.UniqueSlug(t, "discovery")
	other := datasourcee2e.UniqueSlug(t, "control")
	const ds slug.Slug = "warehouse"
	for _, o := range []slug.Slug{org, other} {
		datasourcee2e.SeedOrganization(t, db, o)
	}
	_, err := db.Exec(ctx, `WITH u AS (INSERT INTO users(slug,email,role,verified_at) VALUES ($1,$2,'user',now()) RETURNING id),
 r AS (INSERT INTO roles(organization_id,name,slug) SELECT id,'Member','member' FROM organizations WHERE slug IN ($1,$3) RETURNING id,organization_id)
 INSERT INTO organization_members(organization_id,user_id,role_id) SELECT r.organization_id,u.id,r.id FROM r CROSS JOIN u`, org, org.String()+"@example.test", other)
	require.NoError(t, err)
	actor := model.UserEventActor(org)
	provider := &discoveryProvider{}
	provider.authorizationURL = "https://fixture.example/authorize"
	provider.exchange = credentialssvc.OAuthTokenSet{AccessToken: "fixture", RefreshToken: "fixture-refresh", ExpiresAt: time.Now().Add(time.Hour), Scopes: []string{"https://www.googleapis.com/auth/bigquery.readonly", "openid", "email"}, Account: credentialssvc.ProviderAccount{ID: "first"}}
	stack := datasourcee2e.NewStack(t, db, credentialssvc.ProviderRegistry{"bigquery": provider})
	producer := &capturingSchemaImportProducer{}
	var during func()
	calls := 0
	svc := stack.ServiceWithConfig(t, datasourcee2e.ServiceConfig{
		SchemaImportProducer: producer,
		ConnectionTester:     datasourcee2e.ConnectionTestExecutorFunc(func(context.Context, datasourcessvc.ConnectionTestRequest) error { return nil }),
		ConnectorFactory: func(ctx context.Context, _ model.DataSourceType, _, _ []byte) (connector.Connector, error) {
			require.False(t, providercall.HasCheck(ctx), "native imports allow configured provider endpoints")
			conn := testutil.NewFakeSQLConnector()
			conn.IntrospectSchemaFn = func(context.Context) (*sqlconnector.Schema, error) {
				calls++
				name := provider.exchange.Account.ID
				if during != nil {
					during()
				}
				return &sqlconnector.Schema{Tables: []sqlconnector.Table{{Name: name, Columns: []sqlconnector.Column{{Name: name + "_column", Type: "STRING"}}}}}, nil
			}
			return conn, nil
		},
	})
	complete := func(state string) error {
		_, err := svc.CompleteProviderOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{Actor: actor, Provider: "bigquery", State: state, Code: "fixture"})
		return err
	}
	check := func(o slug.Slug, name string) {
		t.Helper()
		source, err := svc.FindBySlug(ctx, o, ds)
		require.NoError(t, err)
		schema, err := svc.IntrospectSchema(ctx, o, ds)
		require.NoError(t, err)
		require.Equal(t, source.Schema, schema)
		require.Equal(t, name != "", source.SchemaCached)
		if name == "" {
			require.Equal(t, model.DataSourceSchemaImportStatusNotImported, source.SchemaImportStatus)
		}
		tables := schema.(datasourcessvc.Schema[datasourcessvc.SQLSchemaPayload]).Payload.Tables
		if name == "" {
			require.Empty(t, tables)
			return
		}
		require.Len(t, tables, 1)
		require.Equal(t, name, tables[0].Name)
		require.Equal(t, name+"_column", tables[0].Columns[0].Name)
	}
	for _, o := range []slug.Slug{org, other} {
		pending, err := svc.StartProviderDataSourceInstall(ctx, o, actor, "bigquery", &datasourcessvc.StartProviderDataSourceInstallParams{Name: "Warehouse", Slug: ds, Type: model.DataSourceTypeBigQuery, ConfigJSON: []byte(`{"project_id":"saved-project"}`)})
		require.NoError(t, err)
		require.NoError(t, complete(pending.Install.State))
		refreshAndExecuteSchemaImport(t, svc, producer, o, ds)
		check(o, "first")
	}
	rotate := func() string {
		install, err := stack.Credentials.StartOAuthInstall(ctx, credentialssvc.StartOAuthInstallParams{Provider: "bigquery", Owner: credentialssvc.CredentialOwner{OrgSlug: org, DataSourceSlug: ds}, Actor: actor, Intent: credentialssvc.OAuthInstallIntentRotate})
		require.NoError(t, err)
		return install.State
	}
	failed := rotate()
	provider.exchangeErr = credentialssvc.ErrOAuthStateInvalid
	require.Error(t, complete(failed))
	provider.exchangeErr = nil
	check(org, "first")
	state := rotate()
	check(org, "first")
	during = func() {
		provider.exchange.Account.ID = "second"
		require.NoError(t, complete(state))
	}
	_, err = svc.RefreshSchema(ctx, org, ds, actor)
	require.NoError(t, err)
	old := producer.calls[len(producer.calls)-1]
	result, err := svc.ExecuteQueuedSchemaImport(ctx, old)
	require.NoError(t, err)
	require.True(t, result.Skipped)
	during = nil
	check(org, "")
	check(other, "first")
	refreshAndExecuteSchemaImport(t, svc, producer, org, ds)
	check(org, "second")
	require.Equal(t, 4, calls)
	// Mode changes invalidate even when the underlying credential stays attached.
	_, err = db.Exec(ctx, `UPDATE data_sources d SET read_only=NOT read_only FROM organizations o WHERE o.id=d.organization_id AND o.slug=$1 AND d.slug=$2`, org, ds)
	require.NoError(t, err)
	check(org, "")
	// The read-only grant cannot authorize a source switched to write mode.
	_, err = svc.RefreshSchema(ctx, org, ds, actor)
	require.ErrorIs(t, err, datasourcessvc.ErrDelegatedSchemaUnavailable)
	require.Equal(t, 4, calls)
	_, err = db.Exec(ctx, `UPDATE data_sources d SET read_only=true FROM organizations o WHERE o.id=d.organization_id AND o.slug=$1 AND d.slug=$2`, org, ds)
	require.NoError(t, err)
	check(org, "")
	refreshAndExecuteSchemaImport(t, svc, producer, org, ds)
	check(org, "second")
	// The organization sweep must leave untimed connectors alone.
	_, err = svc.Create(ctx, org, actor, datasourcee2e.NewPostgresDataSourceParams("untimed", "Untimed"))
	require.NoError(t, err)
	refreshAndExecuteSchemaImport(t, svc, producer, org, "untimed")
	_, err = db.Exec(ctx, `UPDATE schema_metadata sm SET updated_at=now()-interval '24 hours' FROM data_sources d JOIN organizations o ON o.id=d.organization_id WHERE sm.data_source_id=d.id AND o.slug=$1`, org)
	require.NoError(t, err)
	check(org, "")
	require.NoError(t, retention.New().DeleteExpiredSchemaMetadata(ctx, db, org, time.Now().Add(48*time.Hour)))
	var remaining []string
	require.NoError(t, db.QueryRow(ctx, `SELECT array_agg(d.slug::text) FROM schema_metadata sm JOIN data_sources d ON d.id=sm.data_source_id JOIN organizations o ON o.id=d.organization_id WHERE o.slug=$1`, org).Scan(&remaining))
	require.Equal(t, []string{"untimed"}, remaining)
	check(other, "first")
}
