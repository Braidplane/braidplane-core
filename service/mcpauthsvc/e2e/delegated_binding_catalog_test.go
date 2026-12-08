package e2e

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	"github.com/Braidplane/braidplane-core/service/proofreceiptsvc"
	transport "github.com/Braidplane/braidplane-core/transport/http"
)

func checkBindingCatalog(t *testing.T, db *pgxpool.Pool, bindingService proofreceiptsvc.BindingResolver, user, writer, machine, native string, request func(*testing.T, string, string, string, string, int) string, server *transport.Server, tokens *mcpauthsvc.TokenService, admission *observedAdmission) {
	t.Helper()
	const (
		org           = "/organizations/first"
		project       = "/projects/visible"
		pipeline      = project + "/pipelines/catalog"
		environment   = "/environments/catalog-qa"
		references    = project + "/data-source-refs"
		bindings      = project + environment + "/data-source-bindings"
		ref           = pipeline + "/data-source-refs/warehouse"
		createRef     = pipeline + "/data-source-refs"
		newRef        = `{"name":"New reference","slug":"new-ref","data_source_type":"postgres","required_capabilities":["pipeline_source"]}`
		updateRef     = `{"name":"Updated reference","data_source_type":"postgres","required_capabilities":["pipeline_source"],"protected_environment_confirmation":"catalog-qa"}`
		binding       = pipeline + environment + "/data-source-bindings/warehouse"
		bindingBody   = `{"data_source_slug":"binding-target","protected_environment_confirmation":"catalog-qa"}`
		sharedSource  = "/data-sources/binding-base"
		projectReady  = project + "/readiness"
		pipelineReady = pipeline + "/readiness"
		projectArgs   = `{"path":{"project_slug":"visible"}}`
		envArgs       = `{"path":{"project_slug":"visible","environment_slug":"catalog-qa"}}`
		pipelineArgs  = `{"path":{"project_slug":"visible","pipeline_slug":"catalog"}}`
		refArgs       = `{"path":{"project_slug":"visible","pipeline_slug":"catalog","data_source_ref_slug":"warehouse"}}`
		bindingArgs   = `{"path":{"project_slug":"visible","pipeline_slug":"catalog","environment_slug":"catalog-qa","data_source_ref_slug":"warehouse"}}`
	)
	withBody := func(path, body string) string { return strings.TrimSuffix(path, "}") + `,"body":` + body + "}" }
	modern := newMCPFixtureCall(t, server, tokens)
	legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
	invoke := func(token, tool, args string) string {
		if token == machine {
			return legacy(token, tool, args, http.StatusOK)
		}
		return modern(token, tool, args, http.StatusOK)
	}
	denied := func(token, tool, args string) {
		t.Helper()
		require.Contains(t, invoke(token, tool, args), "AUTH_FORBIDDEN")
	}
	matches := func(token, tool, args, path string) {
		t.Helper()
		rest := request(t, http.MethodGet, org+path, token, "", http.StatusOK)
		require.JSONEq(t, rest, mcpStructuredResult(t, invoke(token, tool, args)))
	}
	exec := func(sql string) {
		t.Helper()
		_, err := db.Exec(t.Context(), sql)
		require.NoError(t, err)
	}
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(t.Context()), `
UPDATE environments SET protected=false WHERE id=71;
DELETE FROM authorization_scoped_grants WHERE role_id IN (112,125,126,127);`)
		require.NoError(t, err)
	})
	exec(`
UPDATE environments SET protected=true WHERE id=71;
INSERT INTO credentials (id,organization_id,slug,kind,credential_type,status,encrypted_payload) VALUES
    (107,10,'binding-base-key','static_secret','postgres','active','synthetic-secret'::bytea),
    (108,10,'binding-target-key','static_secret','postgres','active','synthetic-secret'::bytea),
    (109,20,'binding-base-key','static_secret','postgres','active','synthetic-secret'::bytea);
INSERT INTO data_sources (id,organization_id,credential_id,slug,name,type,config,is_active) VALUES
    (107,10,107,'binding-base','Local bound source','postgres','{"host":"first.example.test","port":5432,"database":"fixture"}',true),
    (108,10,108,'binding-target','Replacement source','postgres','{"host":"next.example.test","port":5432,"database":"fixture"}',true),
    (109,20,109,'binding-base','Foreign bound source','postgres','{"host":"foreign.example.test","port":5432,"database":"fixture"}',true);
INSERT INTO data_source_refs (id,pipeline_spec_id,slug,name,data_source_type,required_capabilities) VALUES
    (101,71,'warehouse','Local reference','postgres',ARRAY['pipeline_source']),
    (102,73,'warehouse','Foreign reference','postgres',ARRAY['pipeline_source']);
INSERT INTO data_source_bindings (id,organization_id,project_id,pipeline_spec_id,project_environment_id,data_source_ref_id,data_source_id) VALUES
    (101,10,11,71,71,101,107),(102,20,21,73,73,102,109);
INSERT INTO roles (id,organization_id,name,slug) VALUES (112,10,'Binding author','binding-author');
INSERT INTO permissions (resource,action) VALUES ('datasources','read'),('datasources','update'),('datasources','create'),('datasources','delete') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 112,id FROM permissions WHERE resource='datasources' AND action IN ('read','update','create','delete');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,112,'resource','data_source_refs',101),(10,NULL,15,112,'resource','data_source_refs',101),
       (10,19,NULL,112,'resource','data_source_bindings',101),(10,NULL,15,112,'resource','data_source_bindings',101);
`)
	for _, token := range []string{user, machine, native} {
		require.Contains(t, request(t, http.MethodGet, org+ref, token, "", http.StatusOK), "Local reference")
		require.Contains(t, request(t, http.MethodGet, org+binding, token, "", http.StatusOK), "Local bound source")
		for _, path := range []string{references, bindings, sharedSource} {
			request(t, http.MethodGet, org+path, token, "", http.StatusForbidden)
		}
	}
	for _, token := range []string{user, machine} {
		matches(token, "get_data_source_ref", refArgs, ref)
		matches(token, "get_data_source_binding", bindingArgs, binding)
		denied(token, "list_data_source_refs", projectArgs)
		denied(token, "list_data_source_bindings", envArgs)
		denied(token, "get_data_source_binding", strings.Replace(bindingArgs, "visible", "hidden", 1))
		request(t, http.MethodGet, org+pipelineReady, token, "", http.StatusForbidden)
	}
	exec(`
INSERT INTO queries (id,data_source_id,slug,name,data) VALUES
    (104,107,'fetch-orders','Binding readiness operation','{"statement":"{\"type\":\"postgres\",\"sql\":\"SELECT 12345\"}"}');
INSERT INTO roles (id,organization_id,name,slug) VALUES
    (125,10,'Readiness source reader','readiness-source-reader'),(126,10,'Readiness environment reader','readiness-environment-reader'),
    (127,10,'Readiness operation reader','readiness-operation-reader');
INSERT INTO permissions (resource,action) VALUES ('environments','read'),('queries','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 125,id FROM permissions WHERE (resource,action)=('datasources','read')
UNION ALL SELECT 126,id FROM permissions WHERE (resource,action)=('environments','read')
UNION ALL SELECT 127,id FROM permissions WHERE (resource,action)=('queries','read');
`)
	t.Run("compilation checks persisted inputs before saving a plan", func(t *testing.T) {
		checkDelegatedCompilation(t, db, bindingService, user, writer, machine, native, request, server, tokens, admission)
	})
	exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,125,'organization','organizations',10),(10,NULL,15,125,'organization','organizations',10),
       (10,19,NULL,126,'project','projects',11),(10,NULL,15,126,'project','projects',11);
`)
	for _, token := range []string{user, machine} {
		request(t, http.MethodGet, org+pipelineReady, token, "", http.StatusForbidden)
		request(t, http.MethodGet, org+projectReady, token, "", http.StatusForbidden)
	}
	exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,127,'resource','queries',104),(10,NULL,15,127,'resource','queries',104);
`)
	for _, token := range []string{user, machine, native} {
		for _, path := range []string{projectReady, pipelineReady} {
			ready := request(t, http.MethodGet, org+path, token, "", http.StatusOK)
			require.Contains(t, ready, "catalog-qa")
			require.NotContains(t, ready, "SELECT 12345")
		}
		request(t, http.MethodGet, org+strings.Replace(pipelineReady, "/visible/", "/hidden/", 1), token, "", http.StatusForbidden)
	}
	request(t, http.MethodGet, "/organizations/second"+pipelineReady, machine, "", http.StatusUnauthorized)
	exec(`DELETE FROM authorization_scoped_grants WHERE role_id IN (125,126,127)`)
	for _, token := range []string{writer, machine} {
		request(t, http.MethodGet, "/organizations/second"+binding, token, "", http.StatusUnauthorized)
		request(t, http.MethodPut, org+binding, token, bindingBody, http.StatusForbidden)
		request(t, http.MethodPost, org+createRef, token, newRef, http.StatusForbidden)
		denied(token, "upsert_data_source_binding", withBody(bindingArgs, bindingBody))
		denied(token, "create_data_source_ref", withBody(pipelineArgs, newRef))
	}
	exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,112,'project','projects',11),(10,NULL,15,112,'project','projects',11);
`)
	for _, token := range []string{writer, machine} {
		request(t, http.MethodPut, org+binding, token, bindingBody, http.StatusForbidden)
		denied(token, "upsert_data_source_binding", withBody(bindingArgs, bindingBody))
	}
	exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,112,'resource','datasources',108),(10,NULL,15,112,'resource','datasources',108);
`)
	for _, token := range []string{user, machine, native} {
		refs := request(t, http.MethodGet, org+references, token, "", http.StatusOK)
		require.Contains(t, refs, "Local reference")
		require.NotContains(t, refs, "Foreign reference")
		listed := request(t, http.MethodGet, org+bindings, token, "", http.StatusOK)
		require.Contains(t, listed, "Local bound source")
		require.NotContains(t, listed, "Foreign bound source")
		request(t, http.MethodGet, org+sharedSource, token, "", http.StatusForbidden)
	}
	exec(`
WITH extra_ref AS (
    INSERT INTO data_source_refs (pipeline_spec_id,slug,name,data_source_type,required_capabilities)
    VALUES (71,'spare','Second reference','postgres',ARRAY['pipeline_source']) RETURNING id
)
INSERT INTO data_source_bindings (organization_id,project_id,pipeline_spec_id,project_environment_id,data_source_ref_id,data_source_id)
SELECT 10,11,71,71,id,107 FROM extra_ref;
`)
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(t.Context()), "DELETE FROM data_source_refs WHERE pipeline_spec_id=71 AND slug='spare'")
		require.NoError(t, err)
	})
	for _, token := range []string{user, machine} {
		for _, collection := range []struct{ path, tool, args, items string }{
			{references, "list_data_source_refs", projectArgs, "data_source_refs"},
			{bindings, "list_data_source_bindings", envArgs, "data_source_bindings"},
		} {
			load := func(direction, cursor string) map[string]json.RawMessage {
				query := map[string]any{"limit": 1.0}
				params := url.Values{"limit": {"1"}}
				for key, value := range map[string]string{"direction": direction, "cursor": cursor} {
					if value != "" {
						params.Set(key, value)
						query[key] = value
					}
				}
				encoded, err := json.Marshal(query)
				require.NoError(t, err)
				args := strings.TrimSuffix(collection.args, "}") + `,"query":` + string(encoded) + "}"
				rest := request(t, http.MethodGet, org+collection.path+"?"+params.Encode(), token, "", http.StatusOK)
				require.JSONEq(t, rest, mcpStructuredResult(t, invoke(token, collection.tool, args)))
				var page map[string]json.RawMessage
				require.NoError(t, json.Unmarshal([]byte(rest), &page))
				var items []json.RawMessage
				require.NoError(t, json.Unmarshal(page[collection.items], &items))
				require.Len(t, items, 1)
				return page
			}
			cursor := func(page map[string]json.RawMessage, field string) string {
				var value string
				require.NoError(t, json.Unmarshal(page[field], &value))
				require.NotEmpty(t, value)
				return value
			}
			first := load("", "")
			last := load("next", cursor(first, "next_cursor"))
			require.NotEqual(t, first[collection.items], last[collection.items])
			require.Equal(t, first[collection.items], load("prev", cursor(last, "prev_cursor"))[collection.items])
			require.Equal(t, last[collection.items], load("prev", "")[collection.items])
		}
	}
	request(t, http.MethodPut, org+binding, user, bindingBody, http.StatusForbidden)
	denied(user, "upsert_data_source_binding", withBody(bindingArgs, bindingBody))
	request(t, http.MethodPut, org+binding, writer, `{"data_source_slug":"binding-target"}`, http.StatusBadRequest)
	require.Contains(t, invoke(writer, "upsert_data_source_binding", withBody(bindingArgs, `{"data_source_slug":"binding-target"}`)), "CONFIRMATION_REQUIRED")
	require.Contains(t, invoke(writer, "delete_data_source_ref", refArgs), `"isError":true`)
	require.Contains(t, invoke(machine, "delete_data_source_binding", bindingArgs), "CONFIRMATION_REQUIRED")
	updatedMCP := mcpStructuredResult(t, invoke(writer, "upsert_data_source_binding", withBody(bindingArgs, bindingBody)))
	require.Contains(t, updatedMCP, "Replacement source")
	require.NotContains(t, updatedMCP, "next.example.test")
	require.JSONEq(t, request(t, http.MethodGet, org+binding, writer, "", http.StatusOK), updatedMCP)
	for _, token := range []string{writer, machine} {
		updated := request(t, http.MethodPut, org+binding, token, bindingBody, http.StatusOK)
		require.Contains(t, updated, "Replacement source")
		require.NotContains(t, updated, "next.example.test")
		request(t, http.MethodPut, org+strings.Replace(binding, "/visible/", "/hidden/", 1), token, bindingBody, http.StatusForbidden)
	}
	request(t, http.MethodPost, org+createRef, user, newRef, http.StatusForbidden)
	request(t, http.MethodPost, "/organizations/second"+createRef, machine, newRef, http.StatusUnauthorized)
	request(t, http.MethodPost, org+createRef, machine, newRef, http.StatusCreated)
	createdMCP := mcpStructuredResult(t, invoke(machine, "create_data_source_ref", withBody(pipelineArgs, strings.Replace(newRef, "new-ref", "mcp-ref", 1))))
	require.JSONEq(t, request(t, http.MethodGet, org+createRef+"/mcp-ref", machine, "", http.StatusOK), createdMCP)
	request(t, http.MethodPut, org+ref, user, updateRef, http.StatusForbidden)
	denied(user, "update_data_source_ref", withBody(refArgs, updateRef))
	request(t, http.MethodPut, org+ref, writer, strings.Replace(updateRef, `,"protected_environment_confirmation":"catalog-qa"`, "", 1), http.StatusBadRequest)
	require.Contains(t, request(t, http.MethodPut, org+ref, writer, updateRef, http.StatusOK), "Updated reference")
	updateMCP := mcpStructuredResult(t, invoke(writer, "update_data_source_ref", withBody(refArgs, strings.Replace(updateRef, "Updated reference", "MCP updated reference", 1))))
	require.Contains(t, updateMCP, "MCP updated reference")
	require.JSONEq(t, request(t, http.MethodGet, org+ref, writer, "", http.StatusOK), updateMCP)
	request(t, http.MethodDelete, org+ref, writer, "", http.StatusBadRequest)
	request(t, http.MethodDelete, org+binding, machine, "", http.StatusBadRequest)
	const confirmation = `,"query":{"protected_environment_confirmation":"catalog-qa"}}`
	require.JSONEq(t, "{}", mcpStructuredResult(t, invoke(machine, "delete_data_source_binding", strings.TrimSuffix(bindingArgs, "}")+confirmation)))
	request(t, http.MethodPut, org+binding, machine, bindingBody, http.StatusOK)
	request(t, http.MethodDelete, org+binding+"?protected_environment_confirmation=catalog-qa", machine, "", http.StatusNoContent)
	request(t, http.MethodDelete, org+ref, writer, "", http.StatusNoContent)
	require.JSONEq(t, "{}", mcpStructuredResult(t, invoke(writer, "delete_data_source_ref", strings.Replace(refArgs, "warehouse", "mcp-ref", 1))))
	request(t, http.MethodGet, org+ref, user, "", http.StatusForbidden)
}
