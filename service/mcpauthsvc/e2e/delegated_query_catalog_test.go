package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/clock"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/postgres/queries"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	transport "github.com/Braidplane/braidplane-core/transport/http"
)

func newQueryCatalog(t *testing.T, stack *datasourcee2e.Stack, repo queries.Repository, sources datasourcessvc.Service, executor queriessvc.ConnectorExecutor) queriessvc.Service {
	t.Helper()
	limits := queriessvc.ExecutionLimits{
		QueryTimeout: 8 * time.Second, ConnectorTimeout: 8 * time.Second, MaxResultRows: 300, MaxFileBytes: 2 << 20,
		MaxResponseBytes: 64 << 10, ConnectorConcurrencyPerDataSource: 1, HTTPTimeout: 3 * time.Second,
		HTTPMaxRedirects: 1, HTTPMaxRequestBytes: 1 << 20, HTTPMaxResponseBytes: 64 << 10, HTTPRetryAttempts: 1,
	}
	svc, err := queriessvc.NewWithExecutionLimits(stack.Txm, repo, sources, executor, stack.Credentials, clock.New(), limits, eventtest.NewProducer(nil))
	require.NoError(t, err)
	return svc
}

func checkQueryCatalog(t *testing.T, db *pgxpool.Pool, readUser, writeUser, machine, native string, request func(*testing.T, string, string, string, string, int) string, server *transport.Server, tokens *mcpauthsvc.TokenService) {
	t.Helper()
	const (
		catalog     = "/organizations/first/data-sources/warehouse/queries"
		foreign     = "/organizations/second/data-sources/warehouse/queries"
		query       = "/orders"
		stored      = `{"type":"postgres","sql":"SELECT 1"}`
		update      = `{"name":"Updated definition","query_statement":{"type":"postgres","sql":"SELECT 2"}}`
		summary     = "/organizations/first/query-execution-summary"
		history     = catalog + query + "/executions"
		queryArgs   = `{"path":{"ds_slug":"warehouse","query_slug":"orders"}}`
		listArgs    = `{"path":{"ds_slug":"warehouse"}}`
		deletedArgs = `{"path":{"ds_slug":"warehouse"},"query":{"include_deleted":true}}`
	)
	newInvoke := func(t *testing.T) func(string, string, string) string {
		modern := newMCPFixtureCall(t, server, tokens)
		legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
		return func(token, name, args string) string {
			t.Helper()
			if token == machine {
				return legacy(token, name, args, http.StatusOK)
			}
			return modern(token, name, args, http.StatusOK)
		}
	}
	invoke := newInvoke(t)
	executionArgs := func(query, run string) string {
		return fmt.Sprintf(`{"path":{"ds_slug":"warehouse","query_slug":%q,"execution_slug":%q}}`, query, run)
	}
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
    (101,'local-http','success','{"result_type":"HTTP","vendor_type":"http","duration_ms":6,
       "http":{"status_code":200,"headers":{"Set-Cookie":"synthetic-private-http-cookie"},"body":{"value":"synthetic-authorized-http"}}}','2025-12-31 00:00:00Z'),
    (101,'local-http-rejected','success','{"result_type":"HTTP","vendor_type":"http","duration_ms":6,
       "http":{"status_code":403,"headers":null,"body":{"value":"synthetic-private-rejection"}}}','2025-12-31 12:00:00Z'),
    (101,'local-success','success','{"result_type":"SQL","vendor_type":"postgres","duration_ms":42,
       "sql":{"rows":[{"value":"synthetic-authorized-row"}],"column_names":["value"],"row_count":1}}','2026-01-01 00:00:00Z'),
    (101,'local-error','failed','{"result_type":"HTTP","vendor_type":"http","duration_ms":12,"error":"synthetic-private-error",
       "http":{"status_code":401,"headers":{"Set-Cookie":"synthetic-private-cookie"},"body":{"error":"synthetic-private-body"}}}','2026-01-02 00:00:00Z'),
    (101,'local-sql-limit','failed','{"result_type":"SQL","vendor_type":"postgres","duration_ms":7,
       "error":"synthetic-private-limit-diagnostic","sql":{"column_names":["value"],"rows":[{"value":"synthetic-private-limit-row"}],"row_count":2}}','2026-01-02 12:00:00Z'),
    (102,'archived-success','success','{}','2026-01-03 00:00:00Z'),
    (103,'foreign-success','success','{}','2026-01-04 00:00:00Z'),
    (105,'sibling-error','failed','{}','2026-01-04 00:00:00Z');
INSERT INTO query_executions (query_id,slug,status,result,executed_at) VALUES
    (101,'legacy-sql','success','{"result_type":"sql","vendor_type":"postgres","sql":{"rows":null,"column_names":null,"row_count":0}}','2025-12-29 01:00:00Z'),
    (101,'mongo-count','success','{"result_type":"mongodb","vendor_type":"mongodb","mongodb":{"operation_type":"count_documents","documents":null,"document_count":2}}','2025-12-29 02:00:00Z'),
    (101,'mongo-insert-many','success','{"result_type":"mongodb","vendor_type":"mongodb","mongodb":{"operation_type":"insert_many","documents":null,"inserted_count":2}}','2025-12-29 03:00:00Z'),
    (101,'stripe-failure','failed','{"result_type":"ObjectRows","vendor_type":"stripe","error":"synthetic-private-stripe-diagnostic","object_rows":{"object_type":"payments","operation":"list","rows":[],"column_names":null,"row_count":0}}','2025-12-29 04:00:00Z');
INSERT INTO query_executions (query_id,slug,status,result,executed_at)
SELECT 101, CASE WHEN kind='workspace_file' THEN 'workspace-pdf' ELSE kind || '-file' END, 'success',
    jsonb_build_object('result_type', result_type, 'vendor_type', vendor, kind,
        jsonb_build_object('operation', operation, 'format', 'file', 'rows', NULL, 'row_count', 0,
            'file', jsonb_build_object('mime_type', 'application/pdf', 'size_bytes', 20, 'digest_algorithm', 'sha256', 'digest', repeat('a',64)))),
    TIMESTAMPTZ '2025-12-30 00:00:00Z'
FROM (VALUES ('ftp','FTP','ftp','read'), ('git','Git','git','read'), ('s3','S3','s3','read'),
    ('workspace_file','WorkspaceFile','google_workspace','export')) AS fixtures(kind,result_type,vendor,operation);
INSERT INTO roles (id,organization_id,name,slug) VALUES (92,10,'Query author','query-author');
INSERT INTO permissions (resource,action) VALUES ('queries','read'),('queries','create'),('queries','update'),('queries','delete'),('queries','restore'),('queries','purge') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 92,id FROM permissions WHERE resource='queries' AND action IN ('read','create','update','delete');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10, actor.member_id, actor.api_key_id, 92, 'resource', 'query_executions', e.id
FROM query_executions e CROSS JOIN (VALUES (19,NULL::bigint),(NULL::integer,15)) actor(member_id,api_key_id)
WHERE e.query_id=101 AND e.slug='local-success';
`)
	for _, token := range []string{readUser, machine} {
		require.Contains(t, request(t, http.MethodGet, history+"/local-success", token, "", http.StatusOK), "synthetic-authorized-row")
		require.JSONEq(t, request(t, http.MethodGet, history+"/local-success", token, "", http.StatusOK),
			mcpStructuredResult(t, invoke(token, "get_query_execution", executionArgs("orders", "local-success"))))
		requireQueryCatalogToolError(t, invoke(token, "get_query_execution", executionArgs("orders", "local-error")), "AUTH_FORBIDDEN")
		requireQueryCatalogToolError(t, invoke(token, "get_query_execution", executionArgs("sibling", "local-success")), "AUTH_FORBIDDEN")
		requireQueryCatalogToolError(t, invoke(token, "list_query_executions", queryArgs), "AUTH_FORBIDDEN")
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
		if token != native {
			require.JSONEq(t, definition, mcpStructuredResult(t, invoke(token, "get_query", queryArgs)))
			requireQueryCatalogToolError(t, invoke(token, "get_query", `{"path":{"ds_slug":"warehouse","query_slug":"sibling"}}`), "AUTH_FORBIDDEN")
			requireQueryCatalogToolError(t, invoke(token, "get_query", `{"path":{"ds_slug":"repository","query_slug":"orders"}}`), "AUTH_FORBIDDEN")
			requireQueryCatalogToolError(t, invoke(token, "get_query", `{"path":{"slug":"second","ds_slug":"warehouse","query_slug":"orders"}}`), "VALIDATION_FAILED")
			requireQueryCatalogToolError(t, invoke(token, "list_queries", listArgs), "AUTH_FORBIDDEN")
		}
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
			require.JSONEq(t, executions, mcpStructuredResult(t, invoke(token, "list_query_executions", queryArgs)))
			for _, execution := range []string{"legacy-sql", "mongo-count", "mongo-insert-many", "stripe-failure", "ftp-file", "git-file", "s3-file", "workspace-pdf"} {
				retained := request(t, http.MethodGet, history+"/"+execution, token, "", http.StatusOK)
				require.Contains(t, executions, execution)
				require.JSONEq(t, retained, mcpStructuredResult(t, invoke(token, "get_query_execution", executionArgs("orders", execution))))
			}
			require.JSONEq(t, failedSQL, mcpStructuredResult(t, invoke(token, "get_query_execution", executionArgs("orders", "local-sql-limit"))))
			const firstArgs = `{"path":{"ds_slug":"warehouse","query_slug":"orders"},"query":{"limit":1.0}}`
			first := mcpStructuredResult(t, invoke(token, "list_query_executions", firstArgs))
			require.JSONEq(t, request(t, http.MethodGet, history+"?limit=1", token, "", http.StatusOK), first)
			var page api.QueryExecutionListResponse
			require.NoError(t, json.Unmarshal([]byte(first), &page))
			require.Len(t, page.Executions, 1)
			require.NotNil(t, page.NextCursor)
			nextArgs := fmt.Sprintf(`{"path":{"ds_slug":"warehouse","query_slug":"orders"},"query":{"limit":1,"cursor":%q,"direction":"next"}}`, *page.NextCursor)
			require.JSONEq(t, request(t, http.MethodGet, history+"?limit=1&direction=next&cursor="+url.QueryEscape(*page.NextCursor), token, "", http.StatusOK),
				mcpStructuredResult(t, invoke(token, "list_query_executions", nextArgs)))
			requireQueryCatalogToolError(t, invoke(token, "get_query_execution_summary", "{}"), "AUTH_FORBIDDEN")

		}
	}
	create := func(identity string) string {
		return fmt.Sprintf(`{"name":%q,"slug":%q,"query_statement":%s}`, identity, identity, stored)
	}
	withBody := func(path, body string) string {
		return strings.TrimSuffix(path, "}") + `,"body":` + body + "}"
	}
	request(t, http.MethodPost, catalog, writeUser, create("blocked"), http.StatusForbidden)
	requireQueryCatalogToolError(t, invoke(writeUser, "create_query", withBody(listArgs, create("blocked"))), "AUTH_FORBIDDEN")
	request(t, http.MethodPut, catalog+query, readUser, update, http.StatusForbidden)
	requireQueryCatalogToolError(t, invoke(readUser, "update_query", withBody(queryArgs, update)), "AUTH_FORBIDDEN")
	otherQuery := strings.Replace(queryArgs, `"orders"`, `"sibling"`, 1)
	requireQueryCatalogToolError(t, invoke(machine, "update_query", withBody(otherQuery, update)), "AUTH_FORBIDDEN")
	exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,92,'resource','datasources',41),(10,NULL,15,92,'resource','datasources',41);
`)
	for _, token := range []string{readUser, machine, native} {
		list := request(t, http.MethodGet, catalog, token, "", http.StatusOK)
		require.Contains(t, list, "Local definition")
		require.NotContains(t, list, "Archived definition")
		require.NotContains(t, list, "Foreign definition")
		if token != native {
			require.JSONEq(t, list, mcpStructuredResult(t, invoke(token, "list_queries", listArgs)))
			require.JSONEq(t, request(t, http.MethodGet, catalog+"?limit=1", token, "", http.StatusOK),
				mcpStructuredResult(t, invoke(token, "list_queries", `{"path":{"ds_slug":"warehouse"},"query":{"limit":1.0}}`)))
			requireQueryCatalogToolError(t, invoke(token, "list_queries", deletedArgs), "AUTH_FORBIDDEN")
		}
		request(t, http.MethodGet, catalog+"?include_deleted=true", token, "", http.StatusForbidden)
	}
	t.Run("large saved definitions can use smaller MCP pages", func(t *testing.T) {
		invoke := newInvoke(t)
		large := `{"type":"postgres","sql":"SELECT '` + strings.Repeat("x", 34*1024) + `'"}`
		_, err := db.Exec(t.Context(), `INSERT INTO queries (data_source_id,slug,name,data)
SELECT 41, 'query-size-fixture-' || n, 'Query size fixture', jsonb_build_object('statement',$1::text)
FROM generate_series(1,3) AS n`, large)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM queries WHERE data_source_id=41 AND slug IN
('query-size-fixture-1','query-size-fixture-2','query-size-fixture-3')`)
			require.NoError(t, err)
		})
		for _, token := range []string{readUser, machine} {
			requireQueryCatalogToolError(t, invoke(token, "list_queries", listArgs), "MCP_RESULT_TOO_LARGE")
			small := invoke(token, "list_queries", `{"path":{"ds_slug":"warehouse"},"query":{"limit":1}}`)
			firstPage := mcpStructuredResult(t, small)
			require.JSONEq(t, request(t, http.MethodGet, catalog+"?limit=1", token, "", http.StatusOK), firstPage)
			var first, second, previous api.QueryListResponse
			require.NoError(t, json.Unmarshal([]byte(firstPage), &first))
			require.Len(t, first.Queries, 1)
			require.NotNil(t, first.NextCursor)
			next := fmt.Sprintf(`{"path":{"ds_slug":"warehouse"},"query":{"limit":1,"cursor":%q,"direction":"next"}}`, *first.NextCursor)
			secondPage := mcpStructuredResult(t, invoke(token, "list_queries", next))
			require.NoError(t, json.Unmarshal([]byte(secondPage), &second))
			require.Len(t, second.Queries, 1)
			require.NotEqual(t, first.Queries[0].Slug, second.Queries[0].Slug)
			require.NotNil(t, second.PrevCursor)
			prev := fmt.Sprintf(`{"path":{"ds_slug":"warehouse"},"query":{"limit":1,"cursor":%q,"direction":"prev"}}`, *second.PrevCursor)
			require.NoError(t, json.Unmarshal([]byte(mcpStructuredResult(t, invoke(token, "list_queries", prev))), &previous))
			require.Len(t, previous.Queries, 1)
			require.Equal(t, first.Queries[0].Slug, previous.Queries[0].Slug)
			require.True(t, previous.HasMore)
			require.Nil(t, previous.PrevCursor)
			require.NotNil(t, previous.NextCursor)
			require.Equal(t, first.NextCursor, previous.NextCursor)
			restPrevious := request(t, http.MethodGet,
				catalog+"?limit=1&direction=prev&cursor="+url.QueryEscape(*second.PrevCursor), token, "", http.StatusOK)
			require.JSONEq(t, restPrevious, mcpStructuredResult(t, invoke(token, "list_queries", prev)))
			nextAgain := fmt.Sprintf(`{"path":{"ds_slug":"warehouse"},"query":{"limit":1,"cursor":%q,"direction":"next"}}`, *previous.NextCursor)
			require.JSONEq(t, secondPage, mcpStructuredResult(t, invoke(token, "list_queries", nextAgain)))
		}
	})
	request(t, http.MethodPost, catalog, readUser, create("blocked"), http.StatusForbidden)
	request(t, http.MethodPost, catalog, writeUser, create("oauth-user-query"), http.StatusCreated)
	request(t, http.MethodPost, catalog, machine, create("oauth-machine-query"), http.StatusCreated)
	withLargeDescription := func(body string) string {
		const contract = `{"name":"typed-rows","representation":"rows","fields":[{"name":"label","type":"string","required":true,"validations":{"min_length":1.0,"max_length":2e1}},{"name":"amount","type":"decimal","required":true,"precision":5.0,"scale":2e0}]}`
		return fmt.Sprintf(`{"description":%q,"timeout_seconds":15.0,"row_limit":2e1,"expected_input_contract":%s,"output_contract":%s,%s`, strings.Repeat("<", 20*1024), contract, contract, strings.TrimPrefix(body, "{"))
	}
	for _, subject := range []struct{ token, querySlug string }{{writeUser, "mcp-user-query"}, {machine, "mcp-machine-query"}} {
		token := subject.token
		receipt := fmt.Sprintf(`{"data_source_slug":"warehouse","slug":%q}`, subject.querySlug)
		created := mcpStructuredResult(t, invoke(token, "create_query", withBody(listArgs, withLargeDescription(create(subject.querySlug)))))
		require.JSONEq(t, receipt, created)
		definition := request(t, http.MethodGet, catalog+"/"+subject.querySlug, token, "", http.StatusOK)
		require.Greater(t, len(definition), 96*1024)
		require.Contains(t, definition, subject.querySlug)
		require.Contains(t, definition, `"timeout_seconds":15`)
		require.Contains(t, definition, `"row_limit":20`)
		for _, field := range []string{`"min_length":1`, `"max_length":20`, `"precision":5`, `"scale":2`} {
			require.Equal(t, 2, strings.Count(definition, field), "expected %s in both saved contracts", field)
		}
		request(t, http.MethodPost, foreign, token, create("blocked"), http.StatusUnauthorized)

		target := strings.Replace(queryArgs, `"orders"`, fmt.Sprintf("%q", subject.querySlug), 1)
		updated := mcpStructuredResult(t, invoke(token, "update_query", withBody(target, withLargeDescription(update))))
		require.JSONEq(t, receipt, updated)
		definition = request(t, http.MethodGet, catalog+"/"+subject.querySlug, token, "", http.StatusOK)
		require.Greater(t, len(definition), 96*1024)
		require.Contains(t, definition, "SELECT 2")
		require.Contains(t, definition, `"timeout_seconds":15`)
		require.Contains(t, definition, `"row_limit":20`)
		for _, field := range []string{`"min_length":1`, `"max_length":20`, `"precision":5`, `"scale":2`} {
			require.Equal(t, 2, strings.Count(definition, field), "expected %s in both saved contracts", field)
		}
		missingFields := strings.Replace(update, `"name":`, `"expected_input_contract":{"name":"rows","representation":"rows"},"name":`, 1)
		requireQueryCatalogToolError(t, invoke(token, "update_query", withBody(target, missingFields)), "VALIDATION_FAILED")
		invalid := strings.Replace(update, `"name":`, `"expected_input_contract":{"name":"rows","representation":"rows","fields":[{"name":"id","type":"integer","validations":{"minimum":1}}]},"name":`, 1)
		request(t, http.MethodPut, catalog+"/"+subject.querySlug, token, invalid, http.StatusBadRequest)
		requireQueryCatalogToolError(t, invoke(token, "update_query", withBody(target, invalid)), "VALIDATION_FAILED")
		require.JSONEq(t, definition, request(t, http.MethodGet, catalog+"/"+subject.querySlug, token, "", http.StatusOK))
		require.JSONEq(t, receipt, mcpStructuredResult(t, invoke(token, "update_query", withBody(target, update))))
		require.JSONEq(t, request(t, http.MethodGet, catalog+"/"+subject.querySlug, token, "", http.StatusOK),
			mcpStructuredResult(t, invoke(token, "get_query", target)))

		require.Contains(t, request(t, http.MethodPut, catalog+query, token, update, http.StatusOK), "SELECT 2")
		request(t, http.MethodPut, foreign+query, token, update, http.StatusUnauthorized)
		request(t, http.MethodGet, foreign+query, token, "", http.StatusUnauthorized)
		request(t, http.MethodPost, catalog+query+"/execute", token, `{}`, http.StatusForbidden)
	}
	exec(`INSERT INTO role_permissions (role_id,permission_id) SELECT 92,id FROM permissions WHERE (resource,action)=('queries','restore')`)
	for _, token := range []string{readUser, machine} {
		deleted := request(t, http.MethodGet, catalog+"?include_deleted=true", token, "", http.StatusOK)
		require.Contains(t, deleted, "Archived definition")
		require.JSONEq(t, deleted, mcpStructuredResult(t, invoke(token, "list_queries", deletedArgs)))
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
		require.JSONEq(t, result, mcpStructuredResult(t, invoke(token, "get_query_execution_summary", "{}")))
		request(t, http.MethodGet, "/organizations/second/query-execution-summary", token, "", http.StatusUnauthorized)
		require.Contains(t, request(t, http.MethodGet, history+"/local-success", token, "", http.StatusOK), "synthetic-authorized-row")
	}
	exec(`DELETE FROM authorization_scoped_grants WHERE role_id=92 AND (scope='organization' OR target_kind='datasources')`)
	request(t, http.MethodDelete, catalog+query, readUser, "", http.StatusForbidden)
	request(t, http.MethodPost, catalog+"/archived/restore", readUser, "", http.StatusForbidden)
	requireQueryCatalogToolError(t, invoke(readUser, "archive_query", queryArgs), "AUTH_FORBIDDEN")
	requireQueryCatalogToolError(t, invoke(readUser, "restore_query", queryArgs), "AUTH_FORBIDDEN")
	for _, token := range []string{writeUser, machine} {
		request(t, http.MethodDelete, foreign+query, token, "", http.StatusUnauthorized)
		request(t, http.MethodDelete, catalog+query, token, "", http.StatusNoContent)
		request(t, http.MethodGet, catalog+query, readUser, "", http.StatusNotFound)
		request(t, http.MethodDelete, catalog+query+"/purge", token, "", http.StatusForbidden)
		request(t, http.MethodPost, catalog+query+"/restore", token, "", http.StatusNoContent)
		require.Contains(t, request(t, http.MethodGet, catalog+query, readUser, "", http.StatusOK), "Updated definition")

		sibling := strings.Replace(queryArgs, "orders", "sibling", 1)
		requireQueryCatalogToolError(t, invoke(token, "archive_query", sibling), "AUTH_FORBIDDEN")
		requireQueryCatalogToolError(t, invoke(token, "restore_query", sibling), "AUTH_FORBIDDEN")
		require.JSONEq(t, "{}", mcpStructuredResult(t, invoke(token, "archive_query", queryArgs)))
		request(t, http.MethodGet, catalog+query, readUser, "", http.StatusNotFound)
		require.JSONEq(t, "{}", mcpStructuredResult(t, invoke(token, "restore_query", queryArgs)))
		require.Contains(t, request(t, http.MethodGet, catalog+query, readUser, "", http.StatusOK), "Updated definition")
		require.Contains(t, request(t, http.MethodGet, history+"/local-success", token, "", http.StatusOK), "synthetic-authorized-row")
	}
	t.Run("purge requires distinct authority on an archived query", func(t *testing.T) {
		invoke := newInvoke(t)
		exec(`INSERT INTO queries (id,data_source_id,slug,name,data,deleted_at) VALUES
    (18981,41,'purge-user','Archived user query',jsonb_build_object('statement',$1::text),now()),
    (18982,41,'purge-machine','Archived machine query',jsonb_build_object('statement',$1::text),now())`, stored)
		exec(`INSERT INTO query_executions (query_id,slug,status,result,executed_at) VALUES
    (18981,'purged-user-history','success','{}',now()),(18982,'purged-machine-history','success','{}',now());
INSERT INTO roles (id,organization_id,name,slug) VALUES (18981,10,'Exact query purge','exact-query-purge');
INSERT INTO role_permissions (role_id,permission_id) SELECT 18981,id FROM permissions WHERE (resource,action)=('queries','purge');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id) VALUES
    (10,19,NULL,18981,'resource','queries',18981),(10,NULL,15,18981,'resource','queries',18982),
    (10,19,NULL,18981,'resource','queries',101),(10,NULL,15,18981,'resource','queries',101);`)
		args := func(query string) string {
			return fmt.Sprintf(`{"path":{"ds_slug":"warehouse","query_slug":%q}}`, query)
		}
		requireQueryCatalogToolError(t, invoke(readUser, "purge_query", args("purge-user")), "AUTH_FORBIDDEN")
		requireQueryCatalogToolError(t, invoke(writeUser, "purge_query", args("purge-machine")), "AUTH_FORBIDDEN")
		requireQueryCatalogToolError(t, invoke(machine, "purge_query", args("purge-user")), "AUTH_FORBIDDEN")
		request(t, http.MethodDelete, foreign+query+"/purge", writeUser, "", http.StatusUnauthorized)
		request(t, http.MethodDelete, catalog+query+"/purge", writeUser, "", http.StatusConflict)
		requireQueryCatalogToolError(t, invoke(machine, "purge_query", queryArgs), "CONFLICT")
		require.JSONEq(t, "{}", mcpStructuredResult(t, invoke(writeUser, "purge_query", args("purge-user"))))
		require.JSONEq(t, "{}", mcpStructuredResult(t, invoke(machine, "purge_query", args("purge-machine"))))
		var remainingQueries, remainingExecutions int
		require.NoError(t, db.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM queries WHERE id IN (18981,18982)),
    (SELECT count(*) FROM query_executions WHERE query_id IN (18981,18982))`).Scan(&remainingQueries, &remainingExecutions))
		require.Zero(t, remainingQueries)
		require.Zero(t, remainingExecutions)
		exec("DELETE FROM authorization_scoped_grants WHERE role_id=18981")
	})
	exec(`DELETE FROM authorization_scoped_grants WHERE role_id=92`)
	request(t, http.MethodGet, catalog+query, readUser, "", http.StatusForbidden)
	for _, token := range []string{readUser, machine} {
		requireQueryCatalogToolError(t, invoke(token, "get_query", queryArgs), "AUTH_FORBIDDEN")
		requireQueryCatalogToolError(t, invoke(token, "list_queries", listArgs), "AUTH_FORBIDDEN")
	}
}

func requireQueryCatalogToolError(t *testing.T, raw, code string) {
	t.Helper()
	var reply struct {
		Result struct {
			IsError bool `json:"isError"`
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"content"`
		} `json:"result"`
	}
	require.NoError(t, json.Unmarshal([]byte(raw), &reply))
	require.True(t, reply.Result.IsError, "%s", raw)
	require.Len(t, reply.Result.Content, 1)
	require.Equal(t, "text", reply.Result.Content[0].Type)
	var detail struct {
		Code string `json:"code"`
	}
	require.NoError(t, json.Unmarshal([]byte(reply.Result.Content[0].Text), &detail))
	require.Equal(t, code, detail.Code)
}
