package e2e

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"testing"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func checkAuditCatalog(t *testing.T, db *pgxpool.Pool, user, machine, native string, request func(*testing.T, string, string, string, string, int) string, modern, legacy func(string, string, string, int) string) {
	t.Helper()
	const org = "/organizations/first"
	const activity = org + "/events"
	const audit = org + "/security-audit-events"
	const export = audit + "/export"
	const activityTool, auditTool, exportTool = "list_events", "list_security_audit_events", "export_security_audit_events"
	const query = `{"query":{"entity_slug":"visible"}}`
	const requestIDQuery = `{"query":{"request_id":"fixture-private-request"}}`
	call := func(token, name, args string) string {
		if token == machine {
			return legacy(token, name, args, http.StatusOK)
		}
		return modern(token, name, args, http.StatusOK)
	}
	exec := func(statement string) {
		t.Helper()
		_, err := db.Exec(t.Context(), statement)
		require.NoError(t, err)
	}
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(t.Context()), `
DELETE FROM events WHERE slug IN ('fixture-activity','fixture-audit','fixture-foreign-audit') OR entity_slug IN ('fixture-event-paging','fixture-audit-export');
DELETE FROM authorization_scoped_grants WHERE role_id=182;
DELETE FROM roles WHERE id=182;
`)
		require.NoError(t, err)
	})
	exec(`
INSERT INTO events (organization_id,slug,actor_type,actor_slug,entity_type,entity_slug,action,event_class,request_id,metadata)
VALUES (10,'fixture-activity','user','member','project','visible','update','activity','fixture-private-activity','{"details":"fixture-private-activity-metadata"}'),
       (10,'fixture-audit','user','member','project','visible','update','security_audit','fixture-private-request','{"details":"fixture-private-audit-metadata","channel":"mcp","mcp_client_fingerprint":"0123456789abcdef01234567"}'),
       (20,'fixture-foreign-audit','user','member','project','visible','update','security_audit','fixture-foreign-request','{}');
INSERT INTO roles (id,organization_id,name,slug) VALUES (182,10,'Event reader','event-reader');
INSERT INTO permissions (resource,action) VALUES ('events','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 182,id FROM permissions WHERE (resource,action)=('events','read');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,182,'project','projects',11),(10,NULL,15,182,'project','projects',11);
`)
	for _, token := range []string{user, machine} {
		for _, name := range []string{activityTool, auditTool, exportTool} {
			require.Contains(t, call(token, name, query), "AUTH_FORBIDDEN")
		}
		for _, path := range []string{activity, audit, export} {
			request(t, http.MethodGet, path, token, "", http.StatusForbidden)
		}
	}
	exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,182,'organization','organizations',10),(10,NULL,15,182,'organization','organizations',10);
`)
	for _, token := range []string{user, machine} {
		general := request(t, http.MethodGet, activity+"?entity_slug=visible", token, "", http.StatusOK)
		require.Contains(t, general, "fixture-activity")
		require.Contains(t, general, `"actor_slug":"member"`)
		require.Contains(t, general, `"entity_slug":"visible"`)
		require.NotContains(t, general, "fixture-private")
		require.NotContains(t, general, "fixture-foreign")
		require.JSONEq(t, general, mcpStructuredResult(t, call(token, activityTool, query)))
		log := request(t, http.MethodGet, audit+"?entity_slug=visible", token, "", http.StatusOK)
		require.Contains(t, log, "fixture-audit")
		require.Contains(t, log, `"mcp_client_fingerprint":"0123456789abcdef01234567"`)
		require.Contains(t, log, `"request_id":null`)
		require.NotContains(t, log, "fixture-activity")
		require.NotContains(t, log, "fixture-private")
		require.NotContains(t, log, "fixture-foreign")
		require.JSONEq(t, log, mcpStructuredResult(t, call(token, auditTool, query)))
		require.Contains(t, call(token, auditTool, requestIDQuery), "VALIDATION_FAILED")
		const page = `{"query":{"entity_slug":"visible","limit":1e0}}`
		require.JSONEq(t, request(t, http.MethodGet, activity+"?entity_slug=visible&limit=1", token, "", http.StatusOK),
			mcpStructuredResult(t, call(token, activityTool, page)))
		require.JSONEq(t, request(t, http.MethodGet, audit+"?entity_slug=visible&limit=1", token, "", http.StatusOK),
			mcpStructuredResult(t, call(token, auditTool, page)))
		exportCSV := func(raw string) string {
			t.Helper()
			var result struct {
				CSV string `json:"csv"`
			}
			require.NoError(t, json.Unmarshal([]byte(mcpStructuredResult(t, raw)), &result))
			return result.CSV
		}
		delegatedCSV := request(t, http.MethodGet, export+"?entity_slug=visible", token, "", http.StatusOK)
		require.Equal(t, delegatedCSV, exportCSV(call(token, exportTool, query)))
		requireMCPErrorCode(t, call(token, exportTool, requestIDQuery), "VALIDATION_FAILED")
		requireMCPErrorCode(t, call(token, exportTool, `{"path":{"slug":"second"}}`), "VALIDATION_FAILED")
		rows, err := csv.NewReader(strings.NewReader(delegatedCSV)).ReadAll()
		require.NoError(t, err)
		require.Len(t, rows, 2)
		require.Equal(t, "fixture-audit", rows[1][2])
		require.Equal(t, "member", rows[1][6])
		require.Equal(t, "visible", rows[1][8])
		require.Empty(t, rows[1][10])
		require.JSONEq(t, `{"channel":"mcp","mcp_client_fingerprint":"0123456789abcdef01234567"}`, rows[1][11])
		for _, path := range []string{audit, export} {
			request(t, http.MethodGet, path+"?request_id=fixture-private-request", token, "", http.StatusBadRequest)
			request(t, http.MethodGet, strings.Replace(path, "/first/", "/second/", 1), token, "", http.StatusUnauthorized)
		}
	}
	exec(`
INSERT INTO events (organization_id,slug,actor_type,entity_type,entity_slug,action,event_class,occurred_at)
SELECT 10,'fixture-audit-export-' || n,'system','project','fixture-audit-export','update','security_audit',
       TIMESTAMPTZ '2000-01-01 00:00:00Z' + n * INTERVAL '1 second'
FROM generate_series(1, 1200) AS n;`)
	const filter = `{"query":{"entity_slug":"fixture-audit-export","occurred_before":"2000-01-01T00:02:01Z"}}`
	want := request(t, http.MethodGet, export+"?entity_slug=fixture-audit-export&occurred_before=2000-01-01T00:02:01Z", user, "", http.StatusOK)
	rows, err := csv.NewReader(strings.NewReader(want)).ReadAll()
	require.NoError(t, err)
	require.Len(t, rows, 121)
	require.Equal(t, "fixture-audit-export-1", rows[1][2])
	require.Equal(t, "fixture-audit-export-120", rows[120][2])
	wire, err := json.Marshal(map[string]string{"csv": want})
	require.NoError(t, err)
	for _, token := range []string{user, machine} {
		require.JSONEq(t, string(wire), mcpStructuredResult(t, call(token, exportTool, filter)))
		tooLarge := call(token, exportTool, `{"query":{"entity_slug":"fixture-audit-export"}}`)
		requireMCPErrorCode(t, tooLarge, "MCP_RESULT_TOO_LARGE")
		require.NotContains(t, tooLarge, "fixture-audit-export")
	}
	for _, path := range []string{audit, export} {
		result := request(t, http.MethodGet, path+"?request_id=fixture-private-request", native, "", http.StatusOK)
		require.Contains(t, result, "fixture-private-audit-metadata")
	}
	exec(`
INSERT INTO events (organization_id,slug,actor_type,entity_type,entity_slug,action,event_class)
VALUES (10,'fixture-page-activity-one','system','project','fixture-event-paging','update','activity'),
       (10,'fixture-page-activity-two','system','project','fixture-event-paging','update','activity'),
       (10,'fixture-page-audit-one','system','project','fixture-event-paging','update','security_audit'),
       (10,'fixture-page-audit-two','system','project','fixture-event-paging','update','security_audit');
INSERT INTO events (organization_id,slug,actor_type,actor_slug,entity_type,entity_slug,action,event_class,request_id,metadata)
VALUES (10,'fixture-page-destination','user','member','alert_destination','fixture-event-paging','update','security_audit','fixture-private-destination','{"type":"email","enabled":true}'),
       (10,'fixture-page-policy','user','member','alert_policy','fixture-event-paging','delete','security_audit','fixture-private-policy','{"scope":"project","destination_count":1}');
`)
	for _, token := range []string{user, machine} {
		for _, target := range []struct{ tool, path string }{{activityTool, activity}, {auditTool, audit}} {
			readEvents := func(entityType string) []api.EventRecord {
				t.Helper()
				query := map[string]string{"entity_slug": "fixture-event-paging"}
				path := target.path + "?entity_slug=fixture-event-paging"
				if entityType != "" {
					query["entity_type"] = entityType
					path += "&entity_type=" + entityType
				}
				wire, err := json.Marshal(map[string]any{"query": query})
				require.NoError(t, err)
				want := request(t, http.MethodGet, path, token, "", http.StatusOK)
				require.JSONEq(t, want, mcpStructuredResult(t, modern(token, target.tool, string(wire), http.StatusOK)))
				require.JSONEq(t, want, mcpStructuredResult(t, legacy(token, target.tool, string(wire), http.StatusOK)))
				var page api.EventListResponse
				require.NoError(t, json.Unmarshal([]byte(want), &page))
				return page.Events
			}
			actions := make(map[api.EventEntityType]api.EventAction)
			for _, event := range readEvents("") {
				require.Nil(t, event.RequestId)
				require.Empty(t, event.Metadata)
				actions[event.EntityType] = event.Action
			}
			require.Equal(t, map[api.EventEntityType]api.EventAction{
				"project": "update", "alert_destination": "update", "alert_policy": "delete",
			}, actions)
			for _, kind := range []string{"alert_destination", "alert_policy"} {
				filtered := readEvents(kind)
				require.Len(t, filtered, 1)
				require.Equal(t, api.EventEntityType(kind), filtered[0].EntityType)
			}

			readPage := func(direction, cursor string) api.EventListResponse {
				t.Helper()
				query := map[string]any{"entity_slug": "fixture-event-paging", "limit": 1, "direction": direction}
				suffix := "?entity_slug=fixture-event-paging&limit=1&direction=" + direction
				if cursor != "" {
					query["cursor"] = cursor
					suffix += "&cursor=" + url.QueryEscape(cursor)
				}
				wire, err := json.Marshal(map[string]any{"query": query})
				require.NoError(t, err)
				result := mcpStructuredResult(t, call(token, target.tool, string(wire)))
				require.JSONEq(t, request(t, http.MethodGet, target.path+suffix, token, "", http.StatusOK), result)
				var page api.EventListResponse
				require.NoError(t, json.Unmarshal([]byte(result), &page))
				require.Len(t, page.Events, 1)
				return page
			}
			first := readPage("next", "")
			require.NotNil(t, first.NextCursor)
			second := readPage("next", *first.NextCursor)
			require.NotNil(t, second.PrevCursor)
			require.Equal(t, first, readPage("prev", *second.PrevCursor))
			last := readPage("prev", "")
			require.NotNil(t, last.PrevCursor)
			require.Nil(t, last.NextCursor)
			require.False(t, last.HasMore)
		}
	}
	exec(`DELETE FROM authorization_scoped_grants WHERE role_id=182 AND scope='organization'`)
	request(t, http.MethodGet, audit, user, "", http.StatusForbidden)
	request(t, http.MethodGet, export, machine, "", http.StatusForbidden)
	requireMCPErrorCode(t, call(user, exportTool, query), "AUTH_FORBIDDEN")
	requireMCPErrorCode(t, call(machine, exportTool, query), "AUTH_FORBIDDEN")
}
