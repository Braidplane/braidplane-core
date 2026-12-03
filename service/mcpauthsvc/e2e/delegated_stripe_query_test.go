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
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/stripeoauth"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

type stripeGrantFixture struct {
	renewals atomic.Int32
}

func (*stripeGrantFixture) OAuthScopePlan() credentialssvc.OAuthScopePlan {
	return credentialssvc.OAuthScopePlan{Required: []string{stripeoauth.Scope}}
}

func (*stripeGrantFixture) AuthorizationURL(context.Context, credentialssvc.AuthorizationURLParams) (string, error) {
	return "https://marketplace.stripe.com/oauth/v2/authorize?client_id=synthetic", nil
}

func (*stripeGrantFixture) ExchangeCode(context.Context, credentialssvc.ExchangeCodeParams) (credentialssvc.OAuthTokenSet, error) {
	return credentialssvc.OAuthTokenSet{
		AccessToken: "synthetic-initial-access", RefreshToken: "synthetic-stripe-refresh",
		ExpiresAt: time.Now().Add(time.Hour), Scopes: []string{stripeoauth.Scope}, Account: credentialssvc.ProviderAccount{ID: "acct_fixture"},
	}, nil
}

func (f *stripeGrantFixture) Refresh(ctx context.Context, req credentialssvc.RefreshParams) (credentialssvc.OAuthTokenSet, error) {
	if err := providercall.Check(ctx); err != nil {
		return credentialssvc.OAuthTokenSet{}, err
	}
	if req.RefreshToken != "synthetic-stripe-refresh" {
		return credentialssvc.OAuthTokenSet{}, xerror.Unexpected().Detail("unexpected fixture refresh token")
	}
	f.renewals.Add(1)
	return credentialssvc.OAuthTokenSet{
		AccessToken: "synthetic-rotated-access", RefreshToken: "synthetic-rotated-refresh",
		ExpiresAt: time.Now().Add(time.Hour), Scopes: []string{stripeoauth.Scope}, Account: credentialssvc.ProviderAccount{ID: "acct_fixture"},
	}, nil
}

func (*stripeGrantFixture) Revoke(context.Context, credentialssvc.RevokeProviderGrantParams) error {
	return xerror.Unexpected().Detail("unexpected fixture token revocation")
}

type stripeQueryFixture struct {
	execute func(context.Context, json.RawMessage) (*result.ExecutionResult, error)
}

func (stripeQueryFixture) Close() error                         { return nil }
func (stripeQueryFixture) TestConnection(context.Context) error { return nil }

func (c stripeQueryFixture) Execute(ctx context.Context, statement json.RawMessage, _ map[string]types.TypedParam, _ ...types.ExecutionLimits) (*result.ExecutionResult, error) {
	return c.execute(ctx, statement)
}

type stripeQueryHandoffFixture func(context.Context, queriessvc.ConnectorExecutionRequest) (*result.ExecutionResult, error)

func (f stripeQueryHandoffFixture) ExecuteConnector(ctx context.Context, req queriessvc.ConnectorExecutionRequest) (*result.ExecutionResult, error) {
	return f(ctx, req)
}

func checkDelegatedStripeSavedQuery(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, providers credentialssvc.ProviderRegistry,
	queries queriessvc.Service, queryExecutor *queriessvc.ConnectorExecutor,
	request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	const path = "/organizations/first/data-sources/stripe-provider/queries/qualified/execute"
	const statement = `{"type":"stripe","operation":"list","object_type":"customers","starting_after":"cus_previous"}`
	const marker = "cus_synthetic_qualified"
	ctx := t.Context()
	provider := &stripeGrantFixture{}
	providers["stripe_test"] = provider
	t.Cleanup(func() { delete(providers, "stripe_test") })
	sources := stack.Service(t, datasourcee2e.ConnectionTestExecutorFunc(func(context.Context, datasourcessvc.ConnectionTestRequest) error { return nil }))
	install, err := sources.StartProviderDataSourceInstall(ctx, "first", model.ExternalEventActor(), "stripe", &datasourcessvc.StartProviderDataSourceInstallParams{
		Name: "Stripe Provider", Slug: "stripe-provider", Type: model.DataSourceTypeStripe, ConfigJSON: []byte(`{"mode":"test"}`),
	})
	require.NoError(t, err)
	_, err = sources.CompleteProviderOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{Provider: "stripe_test", State: install.Install.State, Code: "synthetic-code"})
	require.NoError(t, err)
	data, err := json.Marshal(map[string]string{"statement": statement})
	require.NoError(t, err)
	_, err = queries.Create(ctx, "first", "stripe-provider", model.SystemEventActor(), &queriessvc.CreateParams{Name: "Qualified", Data: data})
	require.NoError(t, err)
	_, err = db.Exec(ctx, `
INSERT INTO roles (organization_id,name,slug) VALUES (10,'Stripe provider fixture','stripe-provider-fixture');
INSERT INTO permissions (resource,action) VALUES ('queries','execute') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
	WHERE r.organization_id=10 AND r.slug='stripe-provider-fixture' AND (p.resource,p.action)=('queries','execute');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
	SELECT 10,actor.member_id,actor.api_key_id,r.id,'resource','queries',q.id FROM queries q JOIN data_sources ds ON q.data_source_id=ds.id
	JOIN roles r ON r.organization_id=ds.organization_id AND r.slug='stripe-provider-fixture'
	CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
	WHERE ds.organization_id=10 AND ds.slug='stripe-provider';`)
	require.NoError(t, err)

	dispatch := make(proposalDispatchFixture, 1)
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	logger := slog.New(slog.DiscardHandler)
	broker, err := executionbroker.New(stack.Txm, cipher, dispatch, 10*time.Second, nil, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	*queryExecutor = broker
	t.Cleanup(func() { *queryExecutor = nil })
	var run atomic.Pointer[stripeQueryFixture]
	isolated, err := executionbroker.New(postgres.NewTransactionManager(proposalExecutorPool(t, db)), cipher, dispatch, 10*time.Second,
		func(_ context.Context, kind model.DataSourceType, config, credential []byte) (connector.Connector, error) {
			assert.Equal(t, model.DataSourceTypeStripe, kind)
			assert.JSONEq(t, `{"mode":"test"}`, string(config))
			assert.JSONEq(t, `{"access_token":"synthetic-rotated-access","oauth_mode":"test"}`, string(credential))
			return *run.Load(), nil
		}, logger, testutil.FakeOperationAdmission{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, isolated.Close()) })

	_, err = db.Exec(ctx, `UPDATE credential_oauth_grants SET access_token_expires_at=clock_timestamp()-interval '1 minute'
		WHERE credential_id=(SELECT credential_id FROM data_sources WHERE organization_id=10 AND slug='stripe-provider')`)
	require.NoError(t, err)
	for _, tc := range []struct {
		name        string
		machine     bool
		status      int
		wantMethods int32
	}{
		{name: "same-account-renewal", status: http.StatusOK, wantMethods: 1},
		{name: "machine-read", machine: true, status: http.StatusOK, wantMethods: 1},
		{name: "source-changed-before-dispatch", status: http.StatusForbidden},
		{name: "authority-lost-during-page", status: http.StatusForbidden, wantMethods: 1},
		{name: "incomplete-page", status: http.StatusUnprocessableEntity, wantMethods: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			token := issueToken(t, tc.machine)
			var calls atomic.Int32
			run.Store(&stripeQueryFixture{execute: func(ctx context.Context, raw json.RawMessage) (*result.ExecutionResult, error) {
				assert.JSONEq(t, statement, string(raw))
				if err := providercall.Check(ctx); err != nil {
					return nil, err
				}
				calls.Add(1)
				if tc.name == "incomplete-page" {
					return result.NewObjectRowsResult("stripe", &result.ObjectRowsResult{}, 0, xerror.ConnectionFailed(xerror.DataSource)), nil
				}
				if tc.name == "authority-lost-during-page" {
					if _, err := db.Exec(ctx, "UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1", oauthflow.HashState(token)); err != nil {
						return nil, err
					}
				}
				rows := &result.ObjectRowsResult{ObjectType: "customers", Operation: "list", Rows: []map[string]any{{"id": marker}}, ColumnNames: []string{"id"}, RowCount: 1}
				return result.NewObjectRowsResult("stripe", rows, 0, nil), nil
			}})
			setMode := func(mode string) error {
				_, err := db.Exec(ctx, `UPDATE data_sources SET config=jsonb_build_object('mode',$1::text)
					WHERE organization_id=10 AND slug='stripe-provider'`, mode)
				return err
			}
			processed := make(chan error, 1)
			go func() {
				select {
				case id := <-dispatch:
					if err := waitForFixtureExecution(ctx, db, id.String()); err != nil {
						processed <- err
						return
					}
					var kind string
					if err := db.QueryRow(ctx, "SELECT kind FROM execution_requests WHERE id=$1", id.String()).Scan(&kind); err != nil {
						processed <- err
						return
					}
					assert.Equal(t, "delegated_stripe_saved_query", kind)
					if tc.name == "source-changed-before-dispatch" {
						if err := setMode("live"); err != nil {
							processed <- err
							return
						}
					}
					_, err := isolated.Process(ctx, id)
					processed <- err
				case <-ctx.Done():
					processed <- ctx.Err()
				}
			}()
			history := func() int {
				t.Helper()
				var count int
				require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM query_executions e JOIN queries q ON q.id=e.query_id
					JOIN data_sources ds ON ds.id=q.data_source_id WHERE ds.organization_id=10 AND ds.slug='stripe-provider'`).Scan(&count))
				return count
			}
			before := history()
			body := request(t, http.MethodPost, path, token, "{}", tc.status)
			require.NoError(t, <-processed)
			if tc.name == "source-changed-before-dispatch" {
				require.NoError(t, setMode("test"))
			}
			require.Equal(t, tc.wantMethods, calls.Load())
			require.EqualValues(t, 1, provider.renewals.Load())
			if tc.status == http.StatusOK {
				require.Contains(t, body, marker)
				require.Equal(t, before+1, history())
			} else {
				require.NotContains(t, body, marker)
				require.Equal(t, before, history())
			}
			require.NotContains(t, body, "synthetic-rotated-access")
		})
	}
	t.Run("connection-revised-during-handoff", func(t *testing.T) {
		*queryExecutor = stripeQueryHandoffFixture(func(ctx context.Context, req queriessvc.ConnectorExecutionRequest) (*result.ExecutionResult, error) {
			_, err := db.Exec(ctx, `UPDATE data_sources SET connection_test_revision=connection_test_revision+1
				WHERE organization_id=10 AND slug='stripe-provider'`)
			if err != nil {
				return nil, err
			}
			return broker.ExecuteConnector(ctx, req)
		})
		t.Cleanup(func() { *queryExecutor = broker })
		request(t, http.MethodPost, path, issueToken(t, false), "{}", http.StatusForbidden)
		require.Empty(t, dispatch)
	})
}
