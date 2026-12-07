package e2e

import (
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	workspace "github.com/Braidplane/braidplane-core/pkg/connector/googleworkspace"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	"github.com/Braidplane/braidplane-core/service/worker/producer"
	transport "github.com/Braidplane/braidplane-core/transport/http"
)

func checkWorkspaceDiscovery(
	t *testing.T, db *pgxpool.Pool, stack *datasourcee2e.Stack, providers credentialssvc.ProviderRegistry, schemaJobs producer.DataSourceSchemaImportProducer,
	server *transport.Server, tokens *mcpauthsvc.TokenService, resource, native string,
	issueUser func(*testing.T, slug.Slug, slug.Slug, mcpauthsvc.ConsentDecision) mcpauthsvc.TokenPair,
	request func(*testing.T, string, string, string, string, int) string,
) {
	t.Helper()
	const (
		source    = "workspace-discovery-fixture"
		base      = "/organizations/first/data-sources/" + source + "/google-workspace"
		listTool  = "list_google_workspace_files"
		listArgs  = `{"path":{"ds_slug":"workspace-discovery-fixture"},"query":{"page_token":"next-fixture"}}`
		fileArgs  = `{"path":{"ds_slug":"workspace-discovery-fixture","file_id":"fixture-sheet"}}`
		fileJSON  = `{"id":"fixture-sheet","name":"Fixture Sheet","mimeType":"application/vnd.google-apps.spreadsheet"}`
		sheetTool = "get_google_workspace_worksheets"
	)
	_, err := db.Exec(t.Context(), `
INSERT INTO roles (organization_id,name,slug) VALUES (10,'Workspace discovery base','workspace-discovery-base');
INSERT INTO users (slug,email,role,verified_at) VALUES ('workspace-discovery-user','workspace-discovery@example.test','user',now());
INSERT INTO organization_members (organization_id,user_id,role_id)
SELECT 10,u.id,r.id FROM users u CROSS JOIN roles r
WHERE u.slug='workspace-discovery-user' AND r.organization_id=10 AND r.slug='workspace-discovery-base';
INSERT INTO api_keys (organization_id,slug,name,token_hash,token_prefix,role_id)
SELECT 10,'workspace-discovery-machine','Workspace discovery machine','synthetic-workspace-discovery','synthetic',id
FROM roles WHERE organization_id=10 AND slug='workspace-discovery-base';`)
	require.NoError(t, err)
	user := issueUser(t, "workspace-discovery-user", "first", mcpauthsvc.ConsentReadWrite).AccessToken
	readOnly := issueUser(t, "workspace-discovery-user", "first", mcpauthsvc.ConsentReadOnly).AccessToken
	registration, err := tokens.RegisterMachineClient(t.Context(), "first", "workspace-discovery-machine")
	require.NoError(t, err)
	machineToken, err := tokens.IssueMachineTokens(t.Context(), registration.MachineClientCredentials, resource)
	require.NoError(t, err)
	machine := machineToken.AccessToken

	calls := []mcpFixtureCall{newMCPFixtureCall(t, server, tokens), newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")}
	for _, call := range calls {
		requireMCPErrorCode(t, call(user, listTool, listArgs, http.StatusOK), "MCP_CAPABILITY_UNAVAILABLE")
	}

	fixture := newWorkspaceProviderFixture(t, db, stack, providers, schemaJobs, source)
	registry, err := connector.NewRegistry([]string{model.DataSourceTypeGoogleWorkspace.String()}, map[model.DataSourceType][]connector.ConnectionMethod{
		model.DataSourceTypeGoogleWorkspace: {{ID: connector.MethodOAuth, Availability: connector.Availability{Code: connector.Available}}},
	})
	require.NoError(t, err)
	server.WithConnectorRegistry(registry)
	t.Cleanup(func() { server.WithConnectorRegistry(nil) })

	_, err = db.Exec(t.Context(), `
INSERT INTO roles (organization_id,name,slug) VALUES (10,'Workspace discovery fixture','workspace-discovery-fixture');
INSERT INTO permissions (resource,action) VALUES ('datasources','read'),('datasources','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
WHERE r.organization_id=10 AND r.slug='workspace-discovery-fixture' AND p.resource='datasources' AND p.action IN ('read','update');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10, actor.member_id, actor.api_key_id, r.id, 'resource', 'datasources', ds.id FROM data_sources ds
JOIN roles r ON r.organization_id=ds.organization_id AND r.slug='workspace-discovery-fixture'
CROSS JOIN (
 SELECT m.id AS member_id,NULL::bigint AS api_key_id FROM organization_members m JOIN users u ON u.id=m.user_id
 WHERE m.organization_id=10 AND u.slug='workspace-discovery-user'
 UNION ALL SELECT NULL::bigint,id FROM api_keys WHERE organization_id=10 AND slug IN ('workspace-discovery-machine','worker')
) actor
WHERE ds.organization_id=10 AND ds.slug='workspace-discovery-fixture';`)
	require.NoError(t, err)
	var revision int64
	require.NoError(t, db.QueryRow(t.Context(), `SELECT connection_test_revision FROM data_sources
WHERE organization_id=10 AND slug=$1`, source).Scan(&revision))

	var providerHits, sheetHits, renewals, identityReads atomic.Int32
	var changeSource, revokeRead atomic.Bool
	var provider http.HandlerFunc = func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/token" && r.Form.Get("grant_type") == "refresh_token" {
			renewals.Add(1)
			_, _ = fmt.Fprintf(w, `{"access_token":"workspace-renewed","expires_in":3600,"token_type":"Bearer","scope":%q}`, "openid email "+workspace.FileScope)
			return
		}
		authorization := r.Header.Get("Authorization")
		if r.URL.Path == "/v1/userinfo" && authorization == "Bearer workspace-renewed" {
			identityReads.Add(1)
			_, _ = fmt.Fprint(w, `{"sub":"workspace-account","email":"fixture@example.test","email_verified":true}`)
			return
		}
		providerHits.Add(1)
		access := "Bearer workspace-initial"
		if renewals.Load() > 0 {
			access = "Bearer workspace-renewed"
		}
		if r.Method != http.MethodGet || authorization != access {
			t.Errorf("unexpected Workspace discovery request %s %s", r.Method, r.URL.Path)
			http.Error(w, "unexpected request", http.StatusBadRequest)
			return
		}
		switch r.URL.Path {
		case "/drive/v3/files":
			if got := r.URL.Query().Get("pageToken"); got != "next-fixture" {
				t.Errorf("incorrect page token %q", got)
			}
			_, _ = fmt.Fprint(w, `{"files":[`+fileJSON+`],"nextPageToken":"another-page"}`)
		case "/drive/v3/files/fixture-sheet":
			var err error
			switch {
			case changeSource.Swap(false):
				_, err = db.Exec(r.Context(), `UPDATE data_sources SET connection_test_revision=connection_test_revision+1
WHERE organization_id=10 AND slug=$1`, source)
			case revokeRead.Swap(false):
				_, err = db.Exec(r.Context(), `DELETE FROM role_permissions WHERE role_id=(SELECT id FROM roles
WHERE organization_id=10 AND slug='workspace-discovery-fixture') AND permission_id=(SELECT id FROM permissions
WHERE resource='datasources' AND action='read')`)
			}
			if err != nil {
				t.Errorf("change discovery fixture authority: %v", err)
				http.Error(w, "fixture update failed", http.StatusInternalServerError)
				return
			}
			_, _ = fmt.Fprint(w, fileJSON)
		case "/v4/spreadsheets/fixture-sheet":
			sheetHits.Add(1)
			_, _ = fmt.Fprint(w, `{"spreadsheetId":"fixture-sheet","properties":{"title":"Fixture Sheet"},"sheets":[{"properties":{"sheetId":1,"title":"Fixture Tab","gridProperties":{"rowCount":2,"columnCount":3}}}]}`)
		default:
			t.Errorf("unexpected Workspace discovery path %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}
	fixture.provider.Store(&provider)

	verifyBody := fmt.Sprintf(`{"file_ids":["fixture-sheet"],"expected_revision":%d}`, revision)
	verifyArgs := `{"path":{"ds_slug":"workspace-discovery-fixture"},"body":` + verifyBody + `}`
	for i, call := range calls {
		actor := []string{user, machine}[i]
		for _, tc := range []struct {
			tool, args, method, path, body string
		}{
			{listTool, listArgs, http.MethodGet, base + "/files?page_token=next-fixture", ""},
			{"get_google_workspace_file", fileArgs, http.MethodGet, base + "/files/fixture-sheet", ""},
			{sheetTool, fileArgs, http.MethodGet, base + "/spreadsheets/fixture-sheet/worksheets", ""},
			{"verify_google_workspace_files", verifyArgs, http.MethodPost, base + "/files/verify", verifyBody},
		} {
			raw := mcpStructuredResult(t, call(actor, tc.tool, tc.args, http.StatusOK))
			rest := request(t, tc.method, tc.path, native, tc.body, http.StatusOK)
			require.JSONEq(t, rest, raw)
			require.NotContains(t, raw, "workspace-initial")
		}
		before := providerHits.Load()
		requireMCPErrorCode(t, call(readOnly, listTool, listArgs, http.StatusOK), "AUTH_FORBIDDEN")
		requireMCPErrorCode(t, call(readOnly, "get_google_workspace_file", fileArgs, http.StatusOK), "AUTH_FORBIDDEN")
		requireMCPErrorCode(t, call(readOnly, sheetTool, fileArgs, http.StatusOK), "AUTH_FORBIDDEN")
		requireMCPErrorCode(t, call(readOnly, "verify_google_workspace_files", verifyArgs, http.StatusOK), "AUTH_FORBIDDEN")
		requireMCPErrorCode(t, call(actor, listTool, `{"path":{"ds_slug":"other-private-source"}}`, http.StatusOK), "AUTH_FORBIDDEN")
		require.Equal(t, before, providerHits.Load())
	}

	before := providerHits.Load()
	staleArgs := fmt.Sprintf(`{"path":{"ds_slug":%q},"body":{"file_ids":["fixture-sheet"],"expected_revision":%d}}`, source, revision+1)
	requireMCPErrorCode(t, calls[0](user, "verify_google_workspace_files", staleArgs, http.StatusOK), "CONFLICT")
	staleREST := fmt.Sprintf(`{"file_ids":["fixture-sheet"],"expected_revision":%d}`, revision+1)
	require.Contains(t, request(t, http.MethodPost, base+"/files/verify", native, staleREST, http.StatusConflict), "DATA_SOURCE_CONNECTION_TEST_CONFLICT")
	require.Equal(t, before, providerHits.Load())
	_, err = db.Exec(t.Context(), `UPDATE credential_oauth_grants SET access_token_expires_at=clock_timestamp()-interval '1 minute'
WHERE credential_id=(SELECT credential_id FROM data_sources WHERE organization_id=10 AND slug=$1)`, source)
	require.NoError(t, err)
	verified := mcpStructuredResult(t, calls[0](user, "verify_google_workspace_files", verifyArgs, http.StatusOK))
	require.Contains(t, verified, "fixture-sheet")
	require.NotContains(t, verified, "workspace-renewed")
	require.EqualValues(t, 1, renewals.Load())
	require.EqualValues(t, 1, identityReads.Load())
	var renewedRevision int64
	require.NoError(t, db.QueryRow(t.Context(), `SELECT connection_test_revision FROM data_sources
WHERE organization_id=10 AND slug=$1`, source).Scan(&renewedRevision))
	require.Equal(t, revision+1, renewedRevision)
	page := mcpStructuredResult(t, calls[0](user, listTool, listArgs, http.StatusOK))
	require.Contains(t, page, "another-page")
	require.EqualValues(t, 1, renewals.Load())

	before, beforeSheets := providerHits.Load(), sheetHits.Load()
	changeSource.Store(true)
	requireMCPErrorCode(t, calls[0](user, sheetTool, fileArgs, http.StatusOK), "AUTH_FORBIDDEN")
	require.Equal(t, before+1, providerHits.Load())
	require.Equal(t, beforeSheets, sheetHits.Load())
	revokeRead.Store(true)
	requireMCPErrorCode(t, calls[1](machine, sheetTool, fileArgs, http.StatusOK), "AUTH_FORBIDDEN")
	require.Equal(t, before+2, providerHits.Load())
	require.Equal(t, beforeSheets, sheetHits.Load())
}
