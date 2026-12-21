package frontend

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWorkspaceRecovery_Setup(t *testing.T) {
	const form = "usage_type=organization&organization_workspace_name=Preview+Team&slug=preview-team&return_to=%2Fdashboard"
	for _, key := range []string{"GET /organizations", "GET /users/profile", "POST /organizations"} {
		t.Run(key, func(t *testing.T) {
			replies := map[string]workspaceAPIReply{
				"GET /organizations": {200, `{"organizations":[]}`},
				"GET /users/profile": {200, `{"email":"user@example.test"}`},
			}
			if key == "GET /organizations" {
				delete(replies, "GET /users/profile")
			}
			replies[key] = workspaceAPIReply{503, "{}"}
			checkWorkspaceResponse(t, "/workspace", form, replies, 503, "Workspace setup failed with status 503.", "Preview Team", "preview-team", "/dashboard")
			replies[key] = workspaceAPIReply{401, "{}"}
			h := checkWorkspaceResponse(t, "/workspace", form, replies, 303)
			require.Equal(t, loginRedirectPath("/workspace"), h.Get("Location"))
		})
	}
	checkWorkspaceResponse(t, "/workspace", "", map[string]workspaceAPIReply{"GET /organizations": {503, "{}"}}, 200, "Failed to load workspace memberships")
	checkWorkspaceResponse(t, "/workspace", "", map[string]workspaceAPIReply{"GET /organizations": {200, "{}"}, "GET /users/profile": {503, "{}"}}, 200, "Failed to load workspace setup")
}

func TestWorkspaceRecovery_GitHubConnectionFeedback(t *testing.T) {
	const page = workspaceOrgPath + "/github"
	const backend = "GET " + workspaceOrgPath + "/github-app-connection"
	for _, tc := range []struct{ flag, message string }{
		{"connected", "GitHub connected."},
		{"disconnected", "GitHub disconnected."},
		{"connect_failed", "GitHub connection could not be completed."},
		{"disconnect_failed", "Could not disconnect GitHub."},
	} {
		checkWorkspaceResponse(t, page+"?"+tc.flag+"=true", "", map[string]workspaceAPIReply{backend: {204, ""}}, 200, tc.message)
	}
	checkWorkspaceResponse(t, page, "", map[string]workspaceAPIReply{backend: {200, `{"account_login":"preview-team"}`}}, 200, "preview-team")
	checkWorkspaceResponse(t, page, "", map[string]workspaceAPIReply{backend: {403, "{}"}}, 403)
	checkWorkspaceResponse(t, page, "", map[string]workspaceAPIReply{backend: {200, "{"}}, 503)
	checkWorkspaceResponse(t, page, "", map[string]workspaceAPIReply{"GET " + workspaceOrgPath: {404, "{}"}}, 404)
}

func TestWorkspaceRecovery_ConnectionRedirects(t *testing.T) {
	const github = workspaceOrgPath + "/github"
	const gitlab = workspaceOrgPath + "/connections"
	const authorization = "https://provider.example.test/start"
	for _, tc := range []struct {
		path, backend, page, failure, success string
		ok                                    int
	}{
		{github + "/connect", "POST " + workspaceOrgPath + "/github-app-connection/install", github, "?connect_failed=true", authorization, 200},
		{github + "/disconnect", "DELETE " + workspaceOrgPath + "/github-app-connection", github, "?disconnect_failed=true", github + "?disconnected=true", 204},
		{workspaceOrgPath + "/gitlab/connect", "POST " + workspaceOrgPath + "/gitlab-connection/authorization", gitlab, "?provider_oauth=connect_failed", authorization, 201},
		{workspaceOrgPath + "/gitlab/disconnect", "DELETE " + workspaceOrgPath + "/gitlab-connection", gitlab, "?provider_oauth=disconnect_failed", gitlab + "?provider_oauth=disconnected", 200},
	} {
		t.Run(tc.path, func(t *testing.T) {
			for _, result := range []struct {
				code     int
				location string
			}{
				{401, loginRedirectPath(tc.page)}, {503, tc.page + tc.failure}, {tc.ok, tc.success},
			} {
				body := "{}"
				if result.location == authorization {
					body = `{"authorization_url":"` + authorization + `"}`
				}
				h := checkWorkspaceResponse(t, tc.path, "more_time=true", map[string]workspaceAPIReply{tc.backend: {result.code, body}}, 303)
				require.Equal(t, result.location, h.Get("Location"))
			}
		})
	}
}

func TestWorkspaceRecovery_ConnectionPartialFailures(t *testing.T) {
	const page = workspaceOrgPath + "/connections"
	const gitlab = "GET " + workspaceOrgPath + "/gitlab-connection"
	const proof = "GET " + workspaceOrgPath + "/proof-configurations"
	checkWorkspaceResponse(t, page, "", map[string]workspaceAPIReply{gitlab: {401, "{}"}}, 401)
	checkWorkspaceResponse(t, page, "", map[string]workspaceAPIReply{gitlab: {403, "{}"}, proof: {403, "{}"}}, 403)
	checkWorkspaceResponse(t, page+"?provider_oauth=expired", "", map[string]workspaceAPIReply{gitlab: {503, "{}"}, proof: {403, "{}"}}, 200, "GitLab authorization expired", "GitLab connection could not be loaded", "read permissions are required")
	checkWorkspaceResponse(t, page+"?provider_oauth=disconnect_failed", "", map[string]workspaceAPIReply{gitlab: {403, "{}"}, proof: {503, "{}"}}, 200, "Could not disconnect GitLab", "Organization read permission", "Proof settings could not be loaded")
	checkWorkspaceResponse(t, page, "", map[string]workspaceAPIReply{gitlab: {204, ""}, proof: {401, "{}"}}, 401)
}

func TestWorkspaceRecovery_ProviderReview(t *testing.T) {
	const secret = "/orgs/acme-hq/environments/prod/secrets/TOKEN/review"
	const grant = workspaceSheetPath + "/provider-grant/revoke/review"
	const workspace = workspaceSheetPath + "/google_workspace/review"
	const backend = workspaceOrgPath + "/data-sources/sheet"
	const revoke = backend + "/provider-grant/revoke"
	const review = "POST " + backend + "/google-workspace/review"
	etag := "grant_etag=%22" + strings.Repeat("a", 64) + "%22"
	checkWorkspaceResponse(t, secret, "value=", nil, 400, "Enter a secret value.")
	checkWorkspaceResponse(t, grant, "grant_etag=short", nil, 400)
	checkWorkspaceResponse(t, grant, "", map[string]workspaceAPIReply{"GET " + revoke: {200, "{}"}}, 502)
	checkWorkspaceResponse(t, workspace, "decision=unknown", nil, 400)
	checkWorkspaceResponse(t, workspace, "decision=decline", map[string]workspaceAPIReply{review: {200, "{}"}}, 200, "You declined access.")
	checkWorkspaceResponse(t, workspace, "decision=accept", map[string]workspaceAPIReply{review: {200, "{}"}}, 502)
	checkWorkspaceResponse(t, workspace, "decision=accept", map[string]workspaceAPIReply{review: {403, "{}"}}, 403, "This review is unavailable.")
	for _, tc := range []struct{ path, form, key string }{
		{secret, "", "GET " + workspaceProdPath + "/secrets/TOKEN/review"},
		{secret, "value=synthetic-write-only&description=Preview", "PUT " + workspaceProdPath + "/secrets/TOKEN"},
		{grant, "", "GET " + revoke},
		{grant, etag, "POST " + revoke},
		{workspace + "?ticket=preview", "", review},
	} {
		h := checkWorkspaceResponse(t, tc.path, tc.form, map[string]workspaceAPIReply{tc.key: {401, "{}"}}, 303)
		require.Equal(t, loginRedirectPath(tc.path), h.Get("Location"))
	}
}

func TestWorkspaceRecovery_DiscoveryFilters(t *testing.T) {
	const filters = "?drive_id=shared&folder_id=reports&mime_type=text%2Fcsv&page_token=next"
	const files = "/google-workspace/files"
	const backend = workspaceOrgPath + "/data-sources/sheet"
	const path = workspaceSheetPath + "/google_workspace/files" + filters
	checkWorkspaceResponse(t, path, "", map[string]workspaceAPIReply{"GET " + backend + files + filters: {200, `{"files":[{"name":"preview.csv"}]}`}}, 200, "preview.csv")
	checkWorkspaceResponse(t, path, "", map[string]workspaceAPIReply{"GET " + backend + files: {200, "{"}}, 503, "File discovery unavailable")
	checkWorkspaceResponse(t, workspaceSheetPath+"/google_workspace/worksheets?spreadsheet_id=preview", "", map[string]workspaceAPIReply{"GET " + backend + "/google-workspace/spreadsheets/preview/worksheets": {200, "{"}}, 503, "Worksheet metadata unavailable")
}
