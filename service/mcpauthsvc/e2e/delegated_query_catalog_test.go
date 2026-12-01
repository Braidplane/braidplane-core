package e2e

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/clock"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/postgres/queries"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

type unavailableConnector struct{ queriessvc.ConnectorExecutor }

func newQueryCatalog(t *testing.T, stack *datasourcee2e.Stack, sources datasourcessvc.Service) queriessvc.Service {
	t.Helper()
	limits := queriessvc.ExecutionLimits{
		QueryTimeout: time.Second, ConnectorTimeout: time.Second, MaxResultRows: 10, MaxFileBytes: 1024,
		MaxResponseBytes: 1024, ConnectorConcurrencyPerDataSource: 1, HTTPTimeout: time.Second,
		HTTPMaxRedirects: 1, HTTPMaxRequestBytes: 1024, HTTPMaxResponseBytes: 1024, HTTPRetryAttempts: 1,
	}
	svc, err := queriessvc.NewWithExecutionLimits(stack.Txm, queries.New(), sources, unavailableConnector{}, stack.Credentials, clock.New(), limits, eventtest.NewProducer(nil))
	require.NoError(t, err)
	return svc
}

func checkQueryCatalog(t *testing.T, db *pgxpool.Pool, readUser, writeUser, machine, native string, request func(*testing.T, string, string, string, string, int) string) {
	t.Helper()
	const (
		catalog = "/organizations/first/data-sources/warehouse/queries"
		foreign = "/organizations/second/data-sources/warehouse/queries"
		query   = "/orders"
		stored  = `{"type":"postgres","sql":"SELECT 1"}`
		update  = `{"name":"Updated definition","query_statement":{"type":"postgres","sql":"SELECT 2"}}`
		summary = "/organizations/first/query-execution-summary"
		history = catalog + query + "/executions"
	)
	exec := func(sql string, args ...any) {
		t.Helper()
		_, err := db.Exec(t.Context(), sql, args...)
		require.NoError(t, err)
	}
	exec(`INSERT INTO queries (id,data_source_id,slug,name,data,deleted_at) VALUES
    (101,41,'orders','Local definition',jsonb_build_object('statement',$1::text),NULL),
    (102,41,'archived','Archived definition',jsonb_build_object('statement',$1::text),now()),
    (103,43,'orders','Foreign definition',jsonb_build_object('statement',$1::text),NULL),
    (105,41,'sibling','Sibling definition',jsonb_build_object('statement',$1::text),NULL)`, stored)
	exec(`
INSERT INTO query_executions (query_id,slug,status,result,executed_at) VALUES
    (101,'local-http','success','{"result_type":"http","type":"http","duration_ms":6,"success":true,
       "payload":{"status_code":200,"headers":{"Set-Cookie":"synthetic-private-http-cookie"},"body":{"value":"synthetic-authorized-http"}}}','2025-12-31 00:00:00Z'),
    (101,'local-http-rejected','success','{"result_type":"http","type":"http","duration_ms":6,"success":true,
       "payload":{"status_code":403,"body":{"value":"synthetic-private-rejection"}}}','2025-12-31 12:00:00Z'),
    (101,'local-success','success','{"result_type":"sql","vendor_type":"postgres","duration_ms":42,
       "sql":{"rows":[{"value":"synthetic-authorized-row"}],"column_names":["value"],"row_count":1}}','2026-01-01 00:00:00Z'),
    (101,'local-error','failed','{"result_type":"http","type":"http","duration_ms":12,"success":false,"error":"synthetic-private-error",
       "payload":{"status_code":401,"headers":{"Set-Cookie":"synthetic-private-cookie"},"body":{"error":"synthetic-private-body"}}}','2026-01-02 00:00:00Z'),
    (101,'local-sql-limit','failed','{"result_type":"sql","type":"postgres","duration_ms":7,"success":false,
       "error":"synthetic-private-limit-diagnostic","payload":{"column_names":["value"],"rows":[{"value":"synthetic-private-limit-row"}],"row_count":2}}','2026-01-02 12:00:00Z'),
    (102,'archived-success','success','{}','2026-01-03 00:00:00Z'),
    (103,'foreign-success','success','{}','2026-01-04 00:00:00Z'),
    (105,'sibling-error','failed','{}','2026-01-04 00:00:00Z');
INSERT INTO roles (id,organization_id,name,slug) VALUES (92,10,'Query author','query-author');
INSERT INTO permissions (resource,action) VALUES ('queries','read'),('queries','create'),('queries','update'),('queries','delete'),('queries','restore'),('queries','purge') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 92,id FROM permissions WHERE resource='queries' AND action IN ('read','create','update','delete','purge');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10, actor.member_id, actor.api_key_id, 92, 'resource', 'query_executions', e.id
FROM query_executions e CROSS JOIN (VALUES (19,NULL::bigint),(NULL::integer,15)) actor(member_id,api_key_id)
WHERE e.query_id=101 AND e.slug='local-success';
`)
	for _, token := range []string{readUser, machine} {
		require.Contains(t, request(t, http.MethodGet, history+"/local-success", token, "", http.StatusOK), "synthetic-authorized-row")
		request(t, http.MethodGet, history+"/local-error", token, "", http.StatusForbidden)
		request(t, http.MethodGet, history, token, "", http.StatusForbidden)
		request(t, http.MethodGet, catalog+"/sibling/executions/local-success", token, "", http.StatusForbidden)
		request(t, http.MethodGet, foreign+query+"/executions/foreign-success", token, "", http.StatusUnauthorized)
	}
	exec(`
DELETE FROM authorization_scoped_grants WHERE role_id=92 AND target_kind='query_executions';
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,92,'resource','queries',101),(10,NULL,15,92,'resource','queries',101);
`)
	for _, token := range []string{readUser, machine, native} {
		definition := request(t, http.MethodGet, catalog+query, token, "", http.StatusOK)
		require.Contains(t, definition, "SELECT 1")
		require.Contains(t, definition, "Local definition")
		request(t, http.MethodGet, catalog, token, "", http.StatusForbidden)
		request(t, http.MethodGet, summary, token, "", http.StatusForbidden)
		executions := request(t, http.MethodGet, history, token, "", http.StatusOK)
		require.Contains(t, executions, "synthetic-authorized-row")
		require.Contains(t, executions, "synthetic-authorized-http")
		require.Contains(t, executions, "local-error")
		require.Contains(t, executions, "local-http-rejected")
		require.Contains(t, executions, "local-sql-limit")
		failedSQL := request(t, http.MethodGet, history+"/local-sql-limit", token, "", http.StatusOK)
		if token == native {
			require.Contains(t, failedSQL, "synthetic-private-limit-row")
		} else {
			require.Contains(t, failedSQL, `"row_count":2`)
			require.NotContains(t, failedSQL, "synthetic-private-limit")
		}
		require.NotContains(t, executions, "foreign-success")
		require.NotContains(t, executions, "sibling-error")
		if token == native {
			require.Contains(t, executions, "synthetic-private-error")
			require.Contains(t, executions, "synthetic-private-cookie")
		} else {
			require.Contains(t, executions, "The saved query execution failed.")
			require.NotContains(t, executions, "synthetic-private-")
		}
	}
	create := func(identity string) string {
		return fmt.Sprintf(`{"name":%q,"slug":%q,"query_statement":%s}`, identity, identity, stored)
	}
	request(t, http.MethodPost, catalog, writeUser, create("blocked"), http.StatusForbidden)
	request(t, http.MethodPut, catalog+query, readUser, update, http.StatusForbidden)
	exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,92,'resource','datasources',41),(10,NULL,15,92,'resource','datasources',41);
`)
	for _, token := range []string{readUser, machine, native} {
		list := request(t, http.MethodGet, catalog, token, "", http.StatusOK)
		require.Contains(t, list, "Local definition")
		require.NotContains(t, list, "Archived definition")
		require.NotContains(t, list, "Foreign definition")
		request(t, http.MethodGet, catalog+"?include_deleted=true", token, "", http.StatusForbidden)
	}
	request(t, http.MethodPost, catalog, readUser, create("blocked"), http.StatusForbidden)
	request(t, http.MethodPost, catalog, writeUser, create("oauth-user-query"), http.StatusCreated)
	request(t, http.MethodPost, catalog, machine, create("oauth-machine-query"), http.StatusCreated)
	for _, token := range []string{writeUser, machine} {
		require.Contains(t, request(t, http.MethodPut, catalog+query, token, update, http.StatusOK), "SELECT 2")
		request(t, http.MethodGet, foreign+query, token, "", http.StatusUnauthorized)
		request(t, http.MethodPost, catalog+query+"/execute", token, `{}`, http.StatusForbidden)
	}
	exec(`INSERT INTO role_permissions (role_id,permission_id) SELECT 92,id FROM permissions WHERE (resource,action)=('queries','restore')`)
	for _, token := range []string{readUser, machine} {
		require.Contains(t, request(t, http.MethodGet, catalog+"?include_deleted=true", token, "", http.StatusOK), "Archived definition")
		request(t, http.MethodGet, summary, token, "", http.StatusForbidden)
	}
	exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,92,'organization','organizations',10),(10,NULL,15,92,'organization','organizations',10);
`)
	for _, token := range []string{readUser, machine} {
		result := request(t, http.MethodGet, summary, token, "", http.StatusOK)
		require.Contains(t, result, "local-success")
		require.NotContains(t, result, "local-error")
		require.NotContains(t, result, "archived-success")
		require.NotContains(t, result, "foreign-success")
		require.NotContains(t, result, "synthetic-private-")
		request(t, http.MethodGet, "/organizations/second/query-execution-summary", token, "", http.StatusUnauthorized)
		require.Contains(t, request(t, http.MethodGet, history+"/local-success", token, "", http.StatusOK), "synthetic-authorized-row")
	}
	exec(`DELETE FROM authorization_scoped_grants WHERE role_id=92 AND scope='organization'`)
	request(t, http.MethodDelete, catalog+query, readUser, "", http.StatusForbidden)
	request(t, http.MethodPost, catalog+"/archived/restore", readUser, "", http.StatusForbidden)
	for _, token := range []string{writeUser, machine} {
		request(t, http.MethodDelete, foreign+query, token, "", http.StatusUnauthorized)
		request(t, http.MethodDelete, catalog+query, token, "", http.StatusNoContent)
		request(t, http.MethodGet, catalog+query, readUser, "", http.StatusNotFound)
		request(t, http.MethodDelete, catalog+query+"/purge", token, "", http.StatusForbidden)
		request(t, http.MethodPost, catalog+query+"/restore", token, "", http.StatusNoContent)
		require.Contains(t, request(t, http.MethodGet, catalog+query, readUser, "", http.StatusOK), "Updated definition")
	}
	exec(`DELETE FROM authorization_scoped_grants WHERE role_id=92`)
	request(t, http.MethodGet, catalog+query, readUser, "", http.StatusForbidden)
}
