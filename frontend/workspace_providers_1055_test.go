package frontend

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWorkspaceSetupRecovery1055(t *testing.T) {
	const form = "usage_type=organization&organization_workspace_name=Preview+Team&slug=preview-team&return_to=%2Fdashboard"
	for _, key := range []string{"GET /organizations", "GET /users/profile", "POST /organizations"} {
		t.Run(key, func(t *testing.T) {
			replies := map[string]reply1055{
				"GET /organizations": {200, `{"organizations":[]}`},
				"GET /users/profile": {200, `{"email":"user@example.test"}`},
			}
			if key == "GET /organizations" {
				delete(replies, "GET /users/profile")
			}
			replies[key] = reply1055{503, "{}"}
			request1055(t, "/workspace", form, replies, 503, "Workspace setup failed with status 503.", "Preview Team", "preview-team", "/dashboard")
			replies[key] = reply1055{401, "{}"}
			h := request1055(t, "/workspace", form, replies, 303)
			require.Equal(t, loginRedirectPath("/workspace"), h.Get("Location"))
		})
	}
	request1055(t, "/workspace", "", map[string]reply1055{"GET /organizations": {503, "{}"}}, 200, "Failed to load workspace memberships")
	request1055(t, "/workspace", "", map[string]reply1055{"GET /organizations": {200, "{}"}, "GET /users/profile": {503, "{}"}}, 200, "Failed to load workspace setup")
}

func TestGitHubConnectionFeedback1055(t *testing.T) {
	const page = org1055 + "/github"
	const backend = "GET " + org1055 + "/github-app-connection"
	for _, tc := range []struct{ flag, message string }{
		{"connected", "GitHub connected."},
		{"disconnected", "GitHub disconnected."},
		{"connect_failed", "GitHub connection could not be completed."},
		{"disconnect_failed", "Could not disconnect GitHub."},
	} {
		request1055(t, page+"?"+tc.flag+"=true", "", map[string]reply1055{backend: {204, ""}}, 200, tc.message)
	}
	request1055(t, page, "", map[string]reply1055{backend: {200, `{"account_login":"preview-team"}`}}, 200, "preview-team")
	request1055(t, page, "", map[string]reply1055{backend: {403, "{}"}}, 403)
	request1055(t, page, "", map[string]reply1055{backend: {200, "{"}}, 503)
	request1055(t, page, "", map[string]reply1055{"GET " + org1055: {404, "{}"}}, 404)
}

func TestConnectionRedirects1055(t *testing.T) {
	const github = org1055 + "/github"
	const gitlab = org1055 + "/connections"
	const authorization = "https://provider.example.test/start"
	for _, tc := range []struct {
		path, backend, page, failure, success string
		ok                                    int
	}{
		{github + "/connect", "POST " + org1055 + "/github-app-connection/install", github, "?connect_failed=true", authorization, 200},
		{github + "/disconnect", "DELETE " + org1055 + "/github-app-connection", github, "?disconnect_failed=true", github + "?disconnected=true", 204},
		{org1055 + "/gitlab/connect", "POST " + org1055 + "/gitlab-connection/authorization", gitlab, "?provider_oauth=connect_failed", authorization, 201},
		{org1055 + "/gitlab/disconnect", "DELETE " + org1055 + "/gitlab-connection", gitlab, "?provider_oauth=disconnect_failed", gitlab + "?provider_oauth=disconnected", 200},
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
				h := request1055(t, tc.path, "more_time=true", map[string]reply1055{tc.backend: {result.code, body}}, 303)
				require.Equal(t, result.location, h.Get("Location"))
			}
		})
	}
}

func TestConnectionPartialFailures1055(t *testing.T) {
	const page = org1055 + "/connections"
	const gitlab = "GET " + org1055 + "/gitlab-connection"
	const proof = "GET " + org1055 + "/proof-configurations"
	request1055(t, page, "", map[string]reply1055{gitlab: {401, "{}"}}, 401)
	request1055(t, page, "", map[string]reply1055{gitlab: {403, "{}"}, proof: {403, "{}"}}, 403)
	request1055(t, page+"?provider_oauth=expired", "", map[string]reply1055{gitlab: {503, "{}"}, proof: {403, "{}"}}, 200, "GitLab authorization expired", "GitLab connection could not be loaded", "read permissions are required")
	request1055(t, page+"?provider_oauth=disconnect_failed", "", map[string]reply1055{gitlab: {403, "{}"}, proof: {503, "{}"}}, 200, "Could not disconnect GitLab", "Organization read permission", "Proof settings could not be loaded")
	request1055(t, page, "", map[string]reply1055{gitlab: {204, ""}, proof: {401, "{}"}}, 401)
}

func TestProviderReviewRecovery1055(t *testing.T) {
	const secret = "/orgs/acme-hq/environments/prod/secrets/TOKEN/review"
	const grant = source1055 + "/provider-grant/revoke/review"
	const workspace = source1055 + "/google_workspace/review"
	const backend = org1055 + "/data-sources/sheet"
	const revoke = backend + "/provider-grant/revoke"
	const review = "POST " + backend + "/google-workspace/review"
	etag := "grant_etag=%22" + strings.Repeat("a", 64) + "%22"
	request1055(t, secret, "value=", nil, 400, "Enter a secret value.")
	request1055(t, grant, "grant_etag=short", nil, 400)
	request1055(t, grant, "", map[string]reply1055{"GET " + revoke: {200, "{}"}}, 502)
	request1055(t, workspace, "decision=unknown", nil, 400)
	request1055(t, workspace, "decision=decline", map[string]reply1055{review: {200, "{}"}}, 200, "You declined access.")
	request1055(t, workspace, "decision=accept", map[string]reply1055{review: {200, "{}"}}, 502)
	request1055(t, workspace, "decision=accept", map[string]reply1055{review: {403, "{}"}}, 403, "This review is unavailable.")
	for _, tc := range []struct{ path, form, key string }{
		{secret, "", "GET " + prod1055 + "/secrets/TOKEN/review"},
		{secret, "value=synthetic-write-only&description=Preview", "PUT " + prod1055 + "/secrets/TOKEN"},
		{grant, "", "GET " + revoke},
		{grant, etag, "POST " + revoke},
		{workspace + "?ticket=preview", "", review},
	} {
		h := request1055(t, tc.path, tc.form, map[string]reply1055{tc.key: {401, "{}"}}, 303)
		require.Equal(t, loginRedirectPath(tc.path), h.Get("Location"))
	}
}

func TestWorkspaceDiscoveryFilters1055(t *testing.T) {
	const filters = "?drive_id=shared&folder_id=reports&mime_type=text%2Fcsv&page_token=next"
	const files = "/google-workspace/files"
	const backend = org1055 + "/data-sources/sheet"
	const path = source1055 + "/google_workspace/files" + filters
	request1055(t, path, "", map[string]reply1055{"GET " + backend + files + filters: {200, `{"files":[{"name":"preview.csv"}]}`}}, 200, "preview.csv")
	request1055(t, path, "", map[string]reply1055{"GET " + backend + files: {200, "{"}}, 503, "File discovery unavailable")
	request1055(t, source1055+"/google_workspace/worksheets?spreadsheet_id=preview", "", map[string]reply1055{"GET " + backend + "/google-workspace/spreadsheets/preview/worksheets": {200, "{"}}, 503, "Worksheet metadata unavailable")
}
