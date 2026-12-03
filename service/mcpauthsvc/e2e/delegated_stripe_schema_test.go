package e2e

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	"github.com/Braidplane/braidplane-core/service/worker/producer"
)

type stripeSchemaFixture struct {
	credentialssvc.Service
	credentialssvc.ProviderRepositoryService
	t *testing.T
}

func (f stripeSchemaFixture) ResolveRuntimeCredential(context.Context, credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
	f.t.Error("Stripe catalog accessed a runtime credential")
	return credentialssvc.RuntimeCredential{}, xerror.Unexpected()
}

func (f stripeSchemaFixture) IntrospectSchema(context.Context, datasourcessvc.SchemaIntrospectionRequest) ([]byte, error) {
	f.t.Error("Stripe catalog crossed the connector execution boundary")
	return nil, xerror.Unexpected()
}

func checkDelegatedStripeSchema(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, providers credentialssvc.ProviderRegistry,
	schemaJobs producer.DataSourceSchemaImportProducer,
	request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	ctx := t.Context()
	provider := &stripeGrantFixture{}
	providers["stripe_test"] = provider
	t.Cleanup(func() { delete(providers, "stripe_test") })
	sources := stack.Service(t, datasourcee2e.ConnectionTestExecutorFunc(func(context.Context, datasourcessvc.ConnectionTestRequest) error { return nil }))
	install, err := sources.StartProviderDataSourceInstall(ctx, "first", model.ExternalEventActor(), "stripe", &datasourcessvc.StartProviderDataSourceInstallParams{
		Name: "Stripe Catalog OAuth", Slug: "stripe-catalog-oauth", Type: model.DataSourceTypeStripe, ConfigJSON: []byte(`{"mode":"test"}`),
	})
	require.NoError(t, err)
	_, err = sources.CompleteProviderOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{Provider: "stripe_test", State: install.Install.State, Code: "synthetic-code"})
	require.NoError(t, err)
	_, err = sources.Create(ctx, "first", model.SystemEventActor(), &datasourcessvc.CreateParams{
		Name: "Stripe Catalog Key", Slug: "stripe-catalog-key", Type: model.DataSourceTypeStripe, ConfigJSON: []byte(`{"mode":"test"}`),
		Credentials: map[string]any{"api_key": "rk_test_synthetic_catalog"},
	})
	require.NoError(t, err)
	_, err = db.Exec(ctx, `
UPDATE credential_oauth_grants SET access_token_expires_at=clock_timestamp()-interval '1 minute'
    WHERE credential_id=(SELECT credential_id FROM data_sources WHERE organization_id=10 AND slug='stripe-catalog-oauth');
INSERT INTO roles (organization_id,name,slug) VALUES (10,'Stripe catalog fixture','stripe-catalog-fixture');
INSERT INTO permissions (resource,action) VALUES ('datasources','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
    WHERE r.organization_id=10 AND r.slug='stripe-catalog-fixture' AND (p.resource,p.action)=('datasources','update');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
    SELECT 10, actor.member_id, actor.api_key_id, r.id, 'resource','datasources',ds.id FROM data_sources ds
    JOIN roles r ON r.organization_id=ds.organization_id AND r.slug='stripe-catalog-fixture'
    CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
    WHERE ds.organization_id=10 AND ds.slug IN ('stripe-catalog-oauth','stripe-catalog-key');`)
	require.NoError(t, err)

	repositories, ok := stack.Credentials.(credentialssvc.ProviderRepositoryService)
	require.True(t, ok)
	newWorker := func(t *testing.T, maxItems int) river.Worker[jobs.DataSourceSchemaImportArgs] {
		t.Helper()
		fixture := stripeSchemaFixture{Service: stack.Credentials, ProviderRepositoryService: repositories, t: t}
		service, err := datasourcessvc.New(stack.Txm, stack.Repo, stack.SchemaRepo, nil, fixture,
			datasourcessvc.NewNoopGitHubAppManager(), datasourcessvc.NewNoopGitLabWebhookManager(), stack.Admission,
			nil, eventtest.NewProducer(nil), schemaJobs, datasourcessvc.ServiceConfig{
				SchemaIntrospectionExecutor: fixture, SchemaMaxItems: maxItems,
			})
		require.NoError(t, err)
		return consumer.NewDataSourceSchemaImportWorker(service, slog.New(slog.DiscardHandler))
	}
	for _, tc := range []struct {
		name, source, change string
		machine              bool
		wantError            error
	}{
		{name: "user_with_expired_provider_token", source: "stripe-catalog-oauth"},
		{name: "machine_with_restricted_key", source: "stripe-catalog-key", machine: true},
		{name: "changed_mode", source: "stripe-catalog-oauth", change: "mode", wantError: authorization.ErrQueuedAuthorityLost},
		{name: "changed_credential", source: "stripe-catalog-key", change: "credential", machine: true, wantError: authorization.ErrQueuedAuthorityLost},
		{name: "revoked_access_token", source: "stripe-catalog-oauth", change: "token", wantError: authorization.ErrQueuedAuthorityLost},
		{name: "incomplete_projection", source: "stripe-catalog-oauth", change: "quota"},
		{name: "revoked_stripe_grant", source: "stripe-catalog-oauth", change: "provider_revoke", wantError: authorization.ErrQueuedAuthorityLost},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			cache := func() (string, string) {
				t.Helper()
				var data, status string
				require.NoError(t, db.QueryRow(ctx, `SELECT coalesce(sm.schema_data::text,''), ds.schema_import_status
FROM data_sources ds LEFT JOIN schema_metadata sm ON sm.data_source_id=ds.id WHERE ds.organization_id=10 AND ds.slug=$1`, tc.source).Scan(&data, &status))
				return data, status
			}
			before, _ := cache()
			token := issueToken(t, tc.machine)
			request(t, http.MethodPost, "/organizations/first/data-sources/"+tc.source+"/schema", token, "", http.StatusAccepted)
			job := &river.Job[jobs.DataSourceSchemaImportArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
			require.NoError(t, db.QueryRow(ctx, `SELECT j.id,j.args,j.queue FROM river_job j JOIN data_sources d ON j.args->>'attempt_id'=d.schema_import_attempt_id
WHERE j.kind='data_source_schema_import' AND d.organization_id=10 AND d.slug=$1`, tc.source).Scan(&job.ID, &job.EncodedArgs, &job.Queue))
			require.Equal(t, jobs.DelegatedDataSourceSchemaImportQueue, job.Queue)
			require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
			require.True(t, job.Args.IsDelegatedStripe())
			require.NotContains(t, string(job.EncodedArgs), "synthetic-initial-access")
			require.NotContains(t, string(job.EncodedArgs), "synthetic-stripe-refresh")
			require.NotContains(t, string(job.EncodedArgs), "rk_test_synthetic_catalog")

			maxItems := 4
			if tc.change == "quota" {
				maxItems = 3
			}
			worker := newWorker(t, maxItems)
			switch tc.change {
			case "mode":
				_, err := db.Exec(ctx, `UPDATE data_sources SET config='{"mode":"live"}' WHERE organization_id=10 AND slug=$1`, tc.source)
				require.NoError(t, err)
			case "credential":
				_, err := db.Exec(ctx, `UPDATE credentials SET updated_at=updated_at+interval '1 second'
WHERE id=(SELECT credential_id FROM data_sources WHERE organization_id=10 AND slug=$1)`, tc.source)
				require.NoError(t, err)
			case "token":
				_, err := db.Exec(ctx, "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(token))
				require.NoError(t, err)
			case "provider_revoke":
				_, err := db.Exec(ctx, `UPDATE credentials SET status='revoked', revoked_at=clock_timestamp(), updated_at=clock_timestamp()
WHERE id=(SELECT credential_id FROM data_sources WHERE organization_id=10 AND slug=$1)`, tc.source)
				require.NoError(t, err)
			}
			workErr := worker.Work(ctx, job)
			if tc.change == "mode" {
				_, err := db.Exec(ctx, `UPDATE data_sources SET config='{"mode":"test"}' WHERE organization_id=10 AND slug=$1`, tc.source)
				require.NoError(t, err)
			}
			if tc.wantError != nil {
				require.ErrorIs(t, workErr, tc.wantError)
			} else {
				require.NoError(t, workErr)
			}
			after, status := cache()
			if tc.change != "" {
				require.NotEmpty(t, before)
				require.Equal(t, "failed", status)
				require.Equal(t, before, after)
				return
			}
			require.Equal(t, "ready", status)
			var schema datasourcessvc.Schema[datasourcessvc.ObjectAPISchemaPayload]
			require.NoError(t, json.Unmarshal([]byte(after), &schema))
			require.Len(t, schema.Payload.Objects, 4)
			require.Equal(t, "customers", schema.Payload.Objects[0].Name)
		})
	}
	require.Zero(t, provider.renewals.Load())
}
