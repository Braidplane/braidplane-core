package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/bigquery/v2"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/Braidplane/braidplane-core/service/worker/producer"
)

func checkDelegatedBigQuerySavedQueries(t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, providers credentialssvc.ProviderRegistry,
	schemaJobs producer.DataSourceSchemaImportProducer, queries queriessvc.Service, queryExecutor *queriessvc.ConnectorExecutor,
	request func(*testing.T, string, string, string, string, int) string, issueToken func(*testing.T, bool) string,
) {
	t.Helper()
	ctx := t.Context()
	const projectConfig = `{"project_id":"saved-project","location":"EU","maximum_bytes_billed":10000000}`
	const metadata = "/bigquery/v2/projects/saved-project/datasets/analytics/tables/orders"
	const submitJob = "/bigquery/v2/projects/saved-project/queries"
	const pollJob = submitJob + "/fixture-job"
	const jobReference = `"jobReference":{"projectId":"saved-project","jobId":"fixture-job","location":"EU"}`
	const marker = "qualified-bigquery-order"
	const readSQL = "SELECT id FROM analytics.orders WHERE priority >= {{minimum}} ORDER BY id LIMIT 2"
	fixture := newBigQueryProviderFixture(t, db, stack, providers, schemaJobs, "bigquery-saved", projectConfig, true)
	*queryExecutor = fixture.control
	t.Cleanup(func() { *queryExecutor = nil })
	for _, source := range []slug.Slug{"bigquery-saved-oauth", "bigquery-saved-static", "bigquery-saved-custom-token"} {
		for name, operation := range map[string]map[string]any{
			"read":    {"sql": readSQL},
			"write":   {"sql": "DELETE FROM analytics.orders WHERE priority = 1"},
			"routine": {"sql": "SELECT analytics.external_function(id) FROM analytics.orders"},
			"foreign": {"sql": "SELECT id FROM `other-project.analytics.orders`"},
			"file":    {"sql": "SELECT id FROM analytics.orders", "format": "file"},
		} {
			operation["type"], operation["operation"] = "bigquery", "query"
			statement, err := json.Marshal(operation)
			require.NoError(t, err)
			data, err := json.Marshal(map[string]string{"statement": string(statement)})
			require.NoError(t, err)
			params := &queriessvc.CreateParams{Name: name, Data: data}
			if name == "read" {
				params.Parameters = []*queriessvc.QueryParameter{{Name: "minimum", DataType: queriessvc.ParameterDataTypeInteger, IsRequired: true}}
			}
			_, err = queries.Create(ctx, "first", source, model.SystemEventActor(), params)
			require.NoError(t, err)
		}
	}
	_, err := db.Exec(ctx, `
INSERT INTO roles (organization_id,name,slug) VALUES (10,'BigQuery saved fixture','bigquery-saved-fixture');
INSERT INTO permissions (resource,action) VALUES ('queries','execute') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
    WHERE r.organization_id=10 AND r.slug='bigquery-saved-fixture' AND p.resource='queries' AND p.action='execute';
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
    SELECT 10, actor.member_id, actor.api_key_id, r.id, 'resource', 'queries', q.id FROM queries q JOIN data_sources ds ON q.data_source_id=ds.id
    JOIN roles r ON r.organization_id=ds.organization_id AND r.slug='bigquery-saved-fixture'
    CROSS JOIN (VALUES (19,NULL::bigint),(NULL,15::bigint)) actor(member_id,api_key_id)
    WHERE ds.organization_id=10 AND ds.slug LIKE 'bigquery-saved-%';`)
	require.NoError(t, err)
	const sourceMatch = ` WHERE organization_id=10 AND slug=$1`
	const credential = `(SELECT credential_id FROM data_sources` + sourceMatch + `)`
	const queryMatch = ` WHERE slug='read' AND data_source_id=(SELECT id FROM data_sources` + sourceMatch + `)`
	for _, tc := range []struct {
		name, query, source, tableKind, change, undo string
		machine, noHandoff, renew, pending           bool
		status, revokeAt                             int
		routes                                       []string
	}{
		{name: "denied_write", query: "write", status: http.StatusForbidden, noHandoff: true},
		{name: "denied_routine", query: "routine", status: http.StatusForbidden, noHandoff: true},
		{name: "denied_foreign_project", query: "foreign", status: http.StatusForbidden, noHandoff: true},
		{name: "denied_file_transfer", query: "file", status: http.StatusForbidden, noHandoff: true},
		{name: "allowed_pending_job", pending: true, routes: []string{metadata, submitJob, pollJob, pollJob}},
		{name: "allowed_service_account", source: "bigquery-saved-static", machine: true, routes: []string{"/token", metadata, submitJob}},
		{name: "denied_custom_token_uri", source: "bigquery-saved-custom-token", status: http.StatusUnprocessableEntity},
		{name: "denied_view", tableKind: `"type":"VIEW"`, status: http.StatusUnprocessableEntity, routes: []string{metadata}},
		{name: "denied_biglake_table", tableKind: `"type":"TABLE","managedTableType":"BIGLAKE","biglakeConfiguration":{}`, status: http.StatusUnprocessableEntity, routes: []string{metadata}},
		{name: "revoked_before_submit", status: http.StatusForbidden, revokeAt: 1, routes: []string{metadata}},
		{name: "revoked_before_poll", pending: true, status: http.StatusForbidden, revokeAt: 2, routes: []string{metadata, submitJob}},
		{name: "revoked_during_result", pending: true, status: http.StatusForbidden, revokeAt: 3, routes: []string{metadata, submitJob, pollJob}},
		{name: "incomplete_query_response", status: http.StatusUnprocessableEntity, routes: []string{metadata, submitJob}},
		{
			name: "mixed_scopes_after_handoff", status: http.StatusForbidden,
			change: `UPDATE credential_oauth_grants SET scopes=array_append(scopes, 'https://www.googleapis.com/auth/bigquery') WHERE credential_id=` + credential,
			undo:   `UPDATE credential_oauth_grants SET scopes=array_remove(scopes, 'https://www.googleapis.com/auth/bigquery') WHERE credential_id=` + credential,
		},
		{
			name: "changed_statement_after_handoff", status: http.StatusForbidden,
			change: `UPDATE queries SET data=jsonb_set(data,'{statement}',to_jsonb(replace(data->>'statement','analytics.orders','analytics.other')))` + queryMatch,
			undo:   `UPDATE queries SET data=jsonb_set(data,'{statement}',to_jsonb(replace(data->>'statement','analytics.other','analytics.orders')))` + queryMatch,
		},
		{
			name: "changed_project_after_handoff", status: http.StatusForbidden,
			change: `UPDATE data_sources SET config=jsonb_set(config,'{project_id}','"other-project"')` + sourceMatch,
			undo:   `UPDATE data_sources SET config='` + projectConfig + `'` + sourceMatch,
		},
		{
			name: "changed_credential_after_handoff", status: http.StatusForbidden,
			change: `UPDATE credentials SET updated_at=updated_at+interval '1 second' WHERE id=` + credential,
			undo:   `UPDATE credentials SET updated_at=updated_at-interval '1 second' WHERE id=` + credential,
		},
		{
			name: "changed_account_after_handoff", status: http.StatusForbidden,
			change: `UPDATE credential_oauth_grants SET account=account || '{"ID":"other"}'::jsonb WHERE credential_id=` + credential,
			undo:   `UPDATE credential_oauth_grants SET account=account || '{"ID":"bigquery-account"}'::jsonb WHERE credential_id=` + credential,
		},
		{name: "revoked_during_renewal", renew: true, status: http.StatusForbidden, noHandoff: true, revokeAt: 1, routes: []string{"/token"}},
		{name: "allowed_after_renewal", renew: true, routes: []string{"/token", "/v1/userinfo", metadata, submitJob}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			source, query := tc.source, tc.query
			if source == "" {
				source = "bigquery-saved-oauth"
			}
			if query == "" {
				query = "read"
			}
			history := func() int {
				t.Helper()
				var count int
				require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM query_executions e JOIN queries q ON q.id=e.query_id
JOIN data_sources ds ON ds.id=q.data_source_id WHERE ds.organization_id=10 AND ds.slug=$1`, source).Scan(&count))
				return count
			}
			before := history()
			token := issueToken(t, tc.machine)
			var calls atomic.Int32
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				call := int(calls.Add(1))
				if call > len(tc.routes) {
					t.Errorf("unexpected provider call %d to %s", call, r.URL.Path)
					http.NotFound(w, r)
					return
				}
				assert.Equal(t, tc.routes[call-1], r.URL.Path)
				if tc.revokeAt == call {
					_, err := db.Exec(ctx, `UPDATE mcp_oauth_credentials SET expires_at=clock_timestamp() WHERE credential_hash=$1`, oauthflow.HashState(token))
					assert.NoError(t, err)
				}
				access := "oauth-initial"
				if tc.renew {
					access = "oauth-renewed"
				} else if source == "bigquery-saved-static" {
					access = "service-account-access"
				}
				switch r.URL.Path {
				case "/token":
					assert.Equal(t, "oauth2.googleapis.com", r.Host)
					if tc.renew {
						assert.Equal(t, "fixture-refresh", r.Form.Get("refresh_token"))
					} else {
						assert.NotEmpty(t, r.Form.Get("assertion"))
					}
					_, _ = fmt.Fprintf(w, `{"access_token":%q,"expires_in":3600,"token_type":"Bearer"}`, access)
					return
				case "/v1/userinfo":
					assert.Equal(t, "openidconnect.googleapis.com", r.Host)
					assert.Equal(t, "Bearer "+access, r.Header.Get("Authorization"))
					_, _ = fmt.Fprint(w, `{"sub":"bigquery-account","email":"fixture@example.test","email_verified":true}`)
					return
				}
				assert.Equal(t, "bigquery.googleapis.com", r.Host)
				assert.Equal(t, "Bearer "+access, r.Header.Get("Authorization"))
				switch r.URL.Path {
				case metadata:
					assert.Equal(t, http.MethodGet, r.Method)
					kind := tc.tableKind
					if kind == "" {
						kind = `"type":"TABLE","managedTableType":"NATIVE"`
					}
					_, _ = fmt.Fprintf(w, `{"tableReference":{"projectId":"saved-project","datasetId":"analytics","tableId":"orders"},%s}`, kind)
				case submitJob:
					assert.Equal(t, http.MethodPost, r.Method)
					var submitted bigquery.QueryRequest
					assert.NoError(t, json.NewDecoder(r.Body).Decode(&submitted))
					assert.Equal(t, "SELECT id FROM `saved-project.analytics.orders` WHERE priority >= @minimum ORDER BY id LIMIT 2", submitted.Query)
					assert.Equal(t, "EU", submitted.Location)
					assert.EqualValues(t, 10000000, submitted.MaximumBytesBilled)
					if assert.Len(t, submitted.QueryParameters, 1) {
						assert.Equal(t, "minimum", submitted.QueryParameters[0].Name)
						assert.Equal(t, "7", submitted.QueryParameters[0].ParameterValue.Value)
					}
					if tc.pending {
						_, _ = fmt.Fprint(w, `{"jobComplete":false,`+jobReference+`}`)
						return
					}
					if tc.name == "incomplete_query_response" {
						w.WriteHeader(http.StatusPartialContent)
					}
					_, _ = fmt.Fprintf(w, `{"jobComplete":true,%s,"schema":{"fields":[{"name":"id","type":"STRING"}]},"totalRows":"1","rows":[{"f":[{"v":%q}]}]}`, jobReference, marker)
				case pollJob:
					assert.Equal(t, http.MethodGet, r.Method)
					assert.Equal(t, "EU", r.URL.Query().Get("location"))
					if call == 3 {
						assert.Empty(t, r.URL.Query().Get("pageToken"))
						_, _ = fmt.Fprintf(w, `{"jobComplete":true,%s,"schema":{"fields":[{"name":"id","type":"STRING"}]},"totalRows":"2","rows":[{"f":[{"v":%q}]}],"pageToken":"next"}`, jobReference, marker)
						return
					}
					assert.Equal(t, "next", r.URL.Query().Get("pageToken"))
					_, _ = fmt.Fprint(w, `{"jobComplete":true,`+jobReference+`,"totalRows":"2","rows":[{"f":[{"v":"second-verified-row"}]}]}`)
				default:
					t.Errorf("unexpected BigQuery path %s", r.URL.Path)
					http.NotFound(w, r)
				}
			})
			fixture.provider.Store(&handler)
			defer fixture.provider.Store(nil)
			if tc.renew {
				_, err := db.Exec(ctx, `UPDATE credential_oauth_grants SET access_token_expires_at=clock_timestamp()-interval '1 minute' WHERE credential_id=`+credential, source)
				require.NoError(t, err)
			}
			processed := make(chan error, 1)
			if !tc.noHandoff {
				go func() {
					select {
					case id := <-fixture.dispatch:
						if err := waitForFixtureExecution(ctx, db, id.String()); err != nil {
							processed <- err
							return
						}
						var kind, subject string
						if err := db.QueryRow(ctx, `SELECT r.kind, coalesce(t.bigquery_account_id,'') FROM execution_requests r
JOIN execution_saved_query_targets t ON t.request_id=r.id WHERE r.id=$1`, id.String()).Scan(&kind, &subject); err != nil {
							processed <- err
							return
						}
						assert.Equal(t, "delegated_bigquery_saved_query", kind)
						if source == "bigquery-saved-oauth" {
							assert.Equal(t, "bigquery-account", subject)
						} else {
							assert.Empty(t, subject)
						}
						if tc.change != "" {
							if _, err := db.Exec(ctx, tc.change, source); err != nil {
								processed <- err
								return
							}
						}
						_, err := fixture.isolated.Process(ctx, id)
						processed <- err
					case <-ctx.Done():
						processed <- ctx.Err()
					}
				}()
			}
			status, params := tc.status, "{}"
			if status == 0 {
				status = http.StatusOK
			}
			if query == "read" {
				params = `{"parameters":{"minimum":7}}`
			}
			response := request(t, http.MethodPost, "/organizations/first/data-sources/"+source+"/queries/"+query+"/execute", token, params, status)
			if !tc.noHandoff {
				require.NoError(t, <-processed)
			}
			if tc.undo != "" {
				_, err := db.Exec(ctx, tc.undo, source)
				require.NoError(t, err)
			}
			if status == http.StatusOK {
				require.Contains(t, response, marker)
				if tc.pending {
					require.Contains(t, response, "second-verified-row")
				}
				require.Equal(t, before+1, history())
			} else {
				require.NotContains(t, response, marker)
				require.Equal(t, before, history())
			}
			require.EqualValues(t, len(tc.routes), calls.Load())
		})
	}
}
