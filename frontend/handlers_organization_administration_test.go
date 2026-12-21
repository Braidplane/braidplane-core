package frontend

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/gofiber/fiber/v3"
	"github.com/gofiber/fiber/v3/middleware/session"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	adminOrg     = "/organizations/north"
	adminAPI     = "/api" + adminOrg
	adminBackend = "/projects/ledger/settings/pipeline-backend"
)

type adminReply struct {
	status int
	body   string
}

type adminScenario struct {
	reads     map[string]adminReply
	checkRead func(*http.Request)
	write     string
	payload   string
	reply     adminReply
	active    string
	htmx      bool
	quickLook bool
}

type adminResult struct {
	header http.Header
	active string
	body   string
}

func (res adminResult) shows(t *testing.T, message string) {
	t.Helper()
	require.Contains(t, res.body, message)
}

// An empty write expectation rejects every mutation, including writes to a different tenant.
func (s adminScenario) run(t *testing.T, path, form string, status int) adminResult {
	t.Helper()
	var writes atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reply := adminReply{200, "{}"}
		if r.Method == http.MethodGet && s.checkRead != nil {
			s.checkRead(r)
		}
		if r.Method != http.MethodGet {
			writes.Add(1)
			assert.Equal(t, s.write, r.Method+" "+r.URL.Path)
			if s.payload != "" {
				body, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				assert.JSONEq(t, s.payload, string(body))
			}
			reply = s.reply
		} else if custom, ok := s.reads[r.URL.Path]; ok {
			reply = custom
		} else {
			switch r.URL.Path {
			case "/api/organizations":
				reply.body = `{"organizations":[{"slug":"south","name":"South","member_role":"viewer"},{"slug":"north","name":"North","member_role":"admin"}]}`
			case adminAPI:
				reply.body = `{"slug":"north","name":"North"}`
			case adminAPI + "/authorization/permissions":
				reply.body = `{"permissions":[{"resource":"*","action":"*"}]}`
			case adminAPI + "/members", adminAPI + "/member-invitations":
				reply.body = `{"prev_cursor":"previous-page","next_cursor":"next-page","has_more":true}`
			case adminAPI + "/projects/ledger":
				reply.body = `{"slug":"ledger","name":"Ledger"}`
			case adminAPI + "/projects":
				reply.body = `{"projects":[{"slug":"ledger","name":"Ledger"}]}`
			case "/api/users/profile":
				reply.body = `{"slug":"test-user","email":"user@example.test","full_name":"Test User"}`
			}
		}
		if reply.status == 0 {
			w.WriteHeader(500)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(reply.status)
		if reply.body != "" && reply.status != 204 {
			_, _ = io.WriteString(w, reply.body)
		}
	}))
	defer server.Close()
	store := session.NewStore()
	router, err := newHandlerTestRouter(server.URL, slog.New(slog.DiscardHandler), store)
	require.NoError(t, err)
	app := fiber.New()
	registerTestSessionRoute(app, store)
	router.RegisterRoutes(app, CommunityPresentation{})
	cookie := getAuthenticatedSessionCookie(t, app)
	request := func(path, form string, status int) adminResult {
		t.Helper()
		method := http.MethodPost
		if form == "" {
			method = http.MethodGet
		}
		req := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(form))
		req.Header.Set("Cookie", cookie)
		if method == http.MethodPost {
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			addCSRFToken(t, app, req)
		}
		if s.quickLook {
			req.Header.Set("HX-Target", "project-quick-look")
		}
		if s.htmx {
			req.Header.Set("HX-Request", "true")
		}
		res, err := app.Test(req)
		require.NoError(t, err)
		defer func() { _ = res.Body.Close() }()
		body, err := io.ReadAll(res.Body)
		require.NoError(t, err)
		require.Equal(t, status, res.StatusCode, "%s redirect %s", path, res.Header.Get("Location"))
		return adminResult{header: res.Header, body: string(body)}
	}
	if s.active != "" {
		request("/_test/session/active-org/"+s.active, "", 200)
	}
	result := request(path, form, status)
	if s.active != "" {
		result.active = request("/_test/session/active-org", "", 200).body
	}
	if s.write == "" {
		require.Zero(t, writes.Load())
	} else {
		require.EqualValues(t, 1, writes.Load())
	}
	return result
}

func TestOrgAdminSwitchMembership(t *testing.T) {
	for _, tc := range []struct {
		slug    string
		failure int
		status  int
		active  string
	}{
		{"north", 0, 303, "north"},
		{"west", 0, 403, "south"},
		{"north", 401, 303, "south"},
		{"north", 503, 500, "south"},
	} {
		t.Run(tc.slug+http.StatusText(tc.status), func(t *testing.T) {
			s := adminScenario{active: "south"}
			if tc.failure != 0 {
				s.reads = map[string]adminReply{"/api/organizations": {tc.failure, "{}"}}
			}
			res := s.run(t, "/organizations/"+tc.slug+"/switch?return_to=/dashboard", "switch=1", tc.status)
			require.Equal(t, tc.active, res.active)
			if tc.failure == 401 {
				require.Contains(t, res.header.Get("Location"), "/auth/login")
			}
		})
	}
}

func TestOrgAdminDeletion(t *testing.T) {
	for _, tc := range []struct {
		start, end string
		status     int
		message    string
	}{
		{"north", "", 204, ""},
		{"south", "south", 204, ""},
		{"north", "north", 400, "Type the exact organization slug"},
		{"north", "north", 403, "permission to delete"},
		{"north", "north", 409, "Remove projects"},
		{"north", "north", 401, ""},
		{"north", "north", 500, "deletion was not confirmed"},
	} {
		t.Run(tc.start+http.StatusText(tc.status), func(t *testing.T) {
			status := tc.status
			if status == 204 || status == 401 {
				status = 303
			}
			s := adminScenario{active: tc.start, write: "DELETE " + adminAPI, payload: `{"confirmation":"north"}`, reply: adminReply{tc.status, "{}"}}
			res := s.run(t, adminOrg+"/delete", "confirmation=north", status)
			require.Equal(t, tc.end, res.active)
			switch tc.status {
			case 204:
				require.Equal(t, "/account", res.header.Get("Location"))
			case 401:
				require.Contains(t, res.header.Get("Location"), "/auth/login")
			default:
				res.shows(t, tc.message)
			}
		})
	}
}

func TestOrgAdminRejectsMalformedTargets(t *testing.T) {
	for _, action := range []string{
		"/switch",
		"/delete",
		"/retention",
		"/projects",
		"/projects/ledger/delete",
		adminBackend,
		"/projects/ledger/environments/enable",
		"/roles",
		"/roles/editor/update",
		"/grants",
		"/grants/example/revoke",
		"/members/invite",
		"/members/alex/role",
		"/members/alex/remove",
	} {
		t.Run(action, func(t *testing.T) { adminScenario{}.run(t, "/organizations/bad_slug"+action, "confirm=1", 400) })
	}
	for _, action := range []string{
		"/roles/bad_slug/update",
		"/roles/bad_slug/archive",
		"/roles/bad_slug/restore",
		"/grants/bad_slug/revoke",
		"/members/bad_slug/role",
		"/members/bad_slug/remove",
		"/projects/ledger/environments/bad_slug/default",
		"/projects/ledger/environments/bad_slug/disable",
		"/projects/bad_slug/delete",
		"/projects/bad_slug/settings/pipeline-backend",
		"/projects/bad_slug/environments/enable",
		"/projects/bad_slug/environments/dev/default",
		"/projects/bad_slug/environments/dev/disable",
	} {
		t.Run(action, func(t *testing.T) { adminScenario{}.run(t, adminOrg+action, "confirm=1", 400) })
	}
	for _, path := range []string{
		"/organizations/bad_slug",
		"/organizations/bad_slug/retention",
		"/organizations/bad_slug/members",
		"/organizations/bad_slug/roles",
		"/organizations/bad_slug/grants",
		"/organizations/bad_slug/projects",
		"/organizations/bad_slug/projects/ledger",
		adminOrg + "/projects/bad_slug",
		adminOrg + "/projects/bad_slug/settings/pipeline-backend/branches",
	} {
		t.Run(path, func(t *testing.T) { adminScenario{}.run(t, path, "", 400) })
	}
}

func TestOrgAdminGrants(t *testing.T) {
	const filter = "?subject_kind=member&subject_slug=alex"
	const apiPath = adminAPI + "/authorization/grants"
	const path = adminOrg + "/grants"
	const form = "subject_kind=member&subject_slug=+alex+&role_slug=reader&scope=project&project_slug=+ledger+&target_slug=+"
	const payload = `{"subject_kind":"member","subject_slug":"alex","role_slug":"reader","scope":"project","project_slug":"ledger"}`
	for _, canManage := range []bool{false, true} {
		s := adminScenario{reads: map[string]adminReply{
			apiPath: {200, `{"grants":[{"slug":"keep","subject_kind":"member","subject_slug":"alex","role_slug":"reader","scope":"organization"},{"slug":"hide","subject_kind":"api_key","subject_slug":"alex","role_slug":"hidden-role","scope":"organization"}]}`},
		}}
		s.checkRead = func(r *http.Request) {
			if r.URL.Path == apiPath {
				assert.Equal(t, "member", r.URL.Query().Get("subject_kind"))
				assert.Equal(t, "alex", r.URL.Query().Get("subject_slug"))
				assert.Equal(t, "page-two", r.URL.Query().Get("cursor"))
				assert.Equal(t, "next", r.URL.Query().Get("direction"))
			}
		}
		if !canManage {
			s.reads[adminAPI+"/authorization/permissions"] = adminReply{403, "{}"}
		}
		res := s.run(t, path+filter+"&cursor=page-two&direction=next", "", 200)
		res.shows(t, "reader")
		require.NotContains(t, res.body, "hidden-role")
		require.Equal(t, canManage, strings.Contains(res.body, "/grants/keep/revoke"))
	}
	malformed := adminScenario{write: "POST " + apiPath, payload: payload, reply: adminReply{201, "{"}}
	malformed.run(t, path+filter, form, 502).shows(t, "Could not add the grant. Try again.")
	adminScenario{reads: map[string]adminReply{apiPath: {200, "{"}}}.run(t, path, "", 502).shows(t, "Could not load role grants. Try again.")
	for _, tc := range []struct {
		code      int
		body, msg string
	}{
		{201, "{}", ""},
		{401, "{}", ""},
		{403, "{}", "permission to perform this grant operation"},
		{409, "{}", "That role grant already exists."},
		{400, `{"error":{"message":"Choose a project"}}`, "Choose a project"},
	} {
		t.Run(http.StatusText(tc.code), func(t *testing.T) {
			status := tc.code
			if status == 201 || status == 401 {
				status = 303
			}
			s := adminScenario{write: "POST " + apiPath, payload: payload, reply: adminReply{tc.code, tc.body}}
			res := s.run(t, path+filter, form, status)
			switch tc.code {
			case 201:
				require.Equal(t, path+filter, res.header.Get("Location"))
			case 401:
				require.Contains(t, res.header.Get("Location"), "/auth/login")
			default:
				res.shows(t, tc.msg)
			}
		})
	}
	for _, code := range []int{204, 404} {
		s := adminScenario{write: "DELETE " + apiPath + "/old", reply: adminReply{code, ""}}
		if code == 204 {
			require.Equal(t, path+filter, s.run(t, path+"/old/revoke"+filter, "confirm=1", 303).header.Get("Location"))
		} else {
			s.run(t, path+"/old/revoke"+filter, "confirm=1", 404).shows(t, "Check the slugs and scope.")
		}
	}
}

func TestOrgAdminValidation(t *testing.T) {
	for _, tc := range []struct{ path, form, message string }{
		{"/projects", "name=+", "Project name is required"},
		{"/projects", "name=Ledger&slug=bad_slug", "Project slug must use"},
		{adminBackend, "mode=managed_abandon", "Choose the saved repository setup"},
		{adminBackend, "mode=managed_create&expected_setup_slug=bad_slug", "before resuming"},
		{"/projects/ledger/environments/enable", "environment_slug=bad_slug", "could not be enabled"},
		{"/roles", "name=Reader", "permission picker has changed"},
		{"/roles", "name=Reader&permission_picker=1&permission=members", "select permissions from the catalog"},
		{"/roles", "name=Reader&permission_picker=1&slug=bad_slug", "role slug must use"},
		{"/roles/editor/update", "name=+", "Role could not be updated"},
		{"/members/alex/role", "role=+", "updating a member"},
	} {
		t.Run(tc.path, func(t *testing.T) { adminScenario{}.run(t, adminOrg+tc.path, tc.form, 400).shows(t, tc.message) })
	}
	res := adminScenario{htmx: true}.run(t, adminOrg+"/members/alex/role", "role=+", 200)
	require.Equal(t, "#members-content", res.header.Get("HX-Retarget"))
	res.shows(t, "updating a member")
	const form = "query_execution_retention_days=10&replay_checkpoint_retention_days=20&run_history_retention_days=30&event_log_retention_days=40"
	expired := adminScenario{write: "PUT " + adminAPI + "/retention", reply: adminReply{401, "{}"}}
	require.Contains(t, expired.run(t, adminOrg+"/retention", form, 303).header.Get("Location"), "/auth/login")
	for _, field := range []string{"replay_checkpoint", "run_history", "event_log"} {
		res := adminScenario{}.run(t, adminOrg+"/retention", strings.Replace(form, field+"_retention_days=", field+"_retention_days=bad", 1), 303)
		require.Contains(t, res.header.Get("Location"), adminOrg+"/retention?retention=error")
	}
}

func TestOrgAdminBackendRejections(t *testing.T) {
	for _, tc := range []struct{ path, form, method, endpoint, message string }{
		{adminOrg + adminBackend, "data_source_slug=git&tracked_branch=main&pipeline_dir=pipelines", "PUT", adminAPI + "/projects/ledger/pipeline-backend", "Pipeline backend settings could not be updated"},
		{adminOrg + "/projects/ledger/delete", "return_to=list", "DELETE", adminAPI + "/projects/ledger", "Project could not be deleted"},
		{"/organizations", "name=New+Team", "POST", "/api/organizations", "Create organization failed"},
		{adminOrg + "/projects", "name=Ledger", "POST", adminAPI + "/projects", "Project could not be created"},
		{adminOrg + "/projects/ledger/delete", "return_to=full", "DELETE", adminAPI + "/projects/ledger", "Project could not be deleted"},
		{adminOrg + adminBackend, "mode=managed_abandon&setup_slug=saved", "POST", adminAPI + "/projects/ledger/repository-setup/abandon", "target could not be changed"},
		{adminOrg + adminBackend, "mode=managed_create&more_time=true", "POST", adminAPI + "/projects/ledger/repository-setup", "Repository setup could not be completed"},
		{adminOrg + "/roles", "name=Reader&permission_picker=1", "POST", adminAPI + "/roles", "Role could not be created"},
		{adminOrg + "/roles/editor/update", "name=Reader&permission_picker=1", "PUT", adminAPI + "/roles/editor", "Role could not be updated"},
		{adminOrg + "/roles/editor/archive", "role_confirmation=editor", "DELETE", adminAPI + "/roles/editor", "Role could not be archived"},
		{adminOrg + "/roles/editor/restore", "confirm=1", "POST", adminAPI + "/roles/editor/restore", "Role could not be restored"},
		{adminOrg + "/members/invite", "email=alex%40example.test&role=reader", "POST", adminAPI + "/member-invitations", "inviting a member"},
		{adminOrg + "/members/alex/role", "role=reader", "PUT", adminAPI + "/members/alex", "updating a member"},
		{adminOrg + "/members/alex/remove", "confirm=1", "DELETE", adminAPI + "/members/alex", "removing a member"},
		{adminOrg + "/member-invitations/invite/resend", "confirm=1", "POST", adminAPI + "/member-invitations/invite/resend", "resending an invitation"},
		{adminOrg + "/member-invitations/invite/revoke", "confirm=1", "POST", adminAPI + "/member-invitations/invite/revoke", "revoking an invitation"},
	} {
		t.Run(tc.path, func(t *testing.T) {
			s := adminScenario{write: tc.method + " " + tc.endpoint, reply: adminReply{401, "{}"}}
			require.Contains(t, s.run(t, tc.path, tc.form, 303).header.Get("Location"), "/auth/login")
			s.reply = adminReply{403, "{}"}
			s.run(t, tc.path, tc.form, 403).shows(t, tc.message)
			if strings.Contains(tc.path, "/member-invitations/") {
				s.htmx = true
				s.run(t, tc.path, tc.form, 200).shows(t, tc.message)
			}
		})
	}
}

func TestOrgAdminReadFailures(t *testing.T) {
	for _, tc := range []struct{ page, endpoint string }{
		{"", ""},
		{"/roles", ""},
		{"/grants", ""},
		{"/retention", ""},
		{"/projects", ""},
		{"/projects/ledger", ""},
		{"/projects/ledger", "/projects/ledger"},
		{adminBackend + "/branches", "/projects/ledger"},
		{"/projects", "/projects"},
		{"/grants", "/authorization/grants"},
		{"/roles", "/roles"},
		{"/members", "/members"},
		{"/members", "/member-invitations"},
		{"/retention", "/retention"},
		{"/retention", "/retention/runs"},
	} {
		t.Run(tc.page+"-"+tc.endpoint, func(t *testing.T) {
			path := adminOrg + tc.page
			endpoint := adminAPI + tc.endpoint
			s := adminScenario{reads: map[string]adminReply{endpoint: {401, "{}"}}}
			require.Contains(t, s.run(t, path, "", 303).header.Get("Location"), "/auth/login")
			for _, code := range []int{404, 503} {
				s.reads[endpoint] = adminReply{code, "{}"}
				if tc.endpoint == "/retention" || tc.endpoint == "/retention/runs" {
					s.run(t, path+"?retention=saved", "", 200).shows(t, "temporarily unavailable")
				} else {
					res := s.run(t, path, "", code)
					require.NotEmpty(t, res.body)
				}
			}
		})
	}
}

func TestOrgAdminMemberReload(t *testing.T) {
	for _, htmx := range []bool{false, true} {
		for _, endpoint := range []string{"/members", "/member-invitations"} {
			s := adminScenario{htmx: htmx, reads: map[string]adminReply{adminAPI + endpoint: {401, "{}"}}}
			status, header := 303, "Location"
			if htmx {
				status, header = 200, "HX-Redirect"
			}
			path := adminOrg + "/members/alex/role"
			require.Contains(t, s.run(t, path, "role=+", status).header.Get(header), "/auth/login")
			s.reads[adminAPI+endpoint] = adminReply{503, "{}"}
			status = 400
			if htmx {
				status = 200
			}
			res := s.run(t, path, "role=+", status)
			if htmx {
				res.shows(t, "loading")
			} else {
				res.shows(t, "updating a member")
			}
		}
	}
}

func TestOrgAdminInvitationOutcomes(t *testing.T) {
	for _, tc := range []struct{ action, success, failure string }{
		{"accept", "Invitation accepted.", "Something went wrong while accepting"},
		{"decline", "Invitation declined.", "Something went wrong while declining"},
	} {
		action := tc.action
		t.Run(action, func(t *testing.T) {
			path := "/member-invitations/" + action
			adminScenario{}.run(t, path+"?token=other", "invitation=stale", 400).shows(t, "missing a token")
			s := adminScenario{write: "POST /api" + path, payload: `{"token":"example"}`}
			s.reply = adminReply{401, `{"error":{"code":"EMAIL_NOT_VERIFIED"}}`}
			s.run(t, path, "token=example", 401).shows(t, "Verify your email address")
			s.reply = adminReply{401, "{}"}
			require.Contains(t, s.run(t, path, "token=example", 303).header.Get("Location"), "/auth/login")
			s.reply = adminReply{409, "{}"}
			s.run(t, path+"?token=example", "confirm=1", 409).shows(t, "could not be processed")
			s.reply = adminReply{200, `{"organization_slug":"north","invitation":{"organization_slug":"north"}}`}
			s.run(t, path, "token=example", 200).shows(t, tc.success)
			path = "/account/member-invitations/north/pending/" + action
			s.write = "POST /api/member-invitations/north/pending/" + action
			s.payload = ""
			if action == "accept" {
				require.Equal(t, adminOrg, s.run(t, path, "confirm=1", 303).header.Get("Location"))
			} else {
				s.run(t, path, "confirm=1", 200).shows(t, "Invitation to north declined.")
			}
			s.reply = adminReply{403, "{}"}
			s.run(t, path, "confirm=1", 403).shows(t, tc.failure)
		})
	}
}

func TestOrgAdminRepositorySetup(t *testing.T) {
	for _, tc := range []struct {
		body    string
		status  int
		message string
	}{
		{`{"authorization_url":"https://github.com/apps/example"}`, 303, "https://github.com/apps/example"},
		{`{"authorization_url":"https://gitlab.com/example"}`, 502, "Provider authorization is unavailable"},
		{`{"status":"pending"}`, 409, "Repository setup is incomplete"},
		{`{"status":"attached"}`, 200, "Private repository created and connected"},
	} {
		s := adminScenario{write: "POST " + adminAPI + "/projects/ledger/repository-setup", reply: adminReply{200, tc.body}}
		res := s.run(t, adminOrg+adminBackend, "mode=managed_create&repository_provider=github&expected_setup_slug=saved&more_time=true", tc.status)
		if tc.status == 303 {
			require.Equal(t, tc.message, res.header.Get("Location"))
		} else {
			res.shows(t, tc.message)
		}
	}
	for _, form := range []string{"data_source_slug=bad_slug", "data_source_slug=git", "data_source_slug=git&tracked_branch=main"} {
		adminScenario{}.run(t, adminOrg+adminBackend, form, 400).shows(t, "Pipeline backend settings could not be updated")
	}
}

func TestOrgAdminExpiredProjectAccess(t *testing.T) {
	for _, endpoint := range []string{"/data-sources", "/environments", "/projects/ledger/environments", "/projects/ledger/pipelines", "/projects/ledger/readiness"} {
		t.Run(endpoint, func(t *testing.T) {
			s := adminScenario{reads: map[string]adminReply{adminAPI + endpoint: {401, "{}"}}}
			res := s.run(t, adminOrg+"/projects/ledger?section=overview", "", 303)
			require.Contains(t, res.header.Get("Location"), "/auth/login")
		})
	}
	s := adminScenario{htmx: true, quickLook: true}
	s.run(t, adminOrg+"/projects", "", 200).shows(t, "project-quick-look")
	s.run(t, adminOrg+"/projects?project_slug=bad_slug", "", 400).shows(t, "invalid project slug")
	for _, endpoint := range []string{"/projects/ledger", "/projects/ledger/environments"} {
		s.reads = map[string]adminReply{adminAPI + endpoint: {401, "{}"}}
		require.Contains(t, s.run(t, adminOrg+"/projects?project_slug=ledger", "", 200).header.Get("HX-Redirect"), "/auth/login")
	}
}

func TestOrgAdminInvitationPaging(t *testing.T) {
	paging := adminScenario{checkRead: func(r *http.Request) {
		switch r.URL.Path {
		case adminAPI + "/member-invitations":
			assert.Equal(t, "middle", r.URL.Query().Get("cursor"))
			assert.Equal(t, "next", r.URL.Query().Get("direction"))
		case adminAPI + "/members":
			assert.Empty(t, r.URL.Query().Get("cursor"))
			assert.Empty(t, r.URL.Query().Get("direction"))
		}
	}}
	res := paging.run(t, adminOrg+"/members?invitation_cursor=middle&direction=next", "", 200)
	res.shows(t, "invitation_cursor=next-page")
	res.shows(t, "invitation_cursor=previous-page")
	for _, action := range []string{"resend", "revoke"} {
		path := "/member-invitations/invite/" + action
		s := adminScenario{write: "POST " + adminAPI + path, reply: adminReply{200, `{"slug":"invite","email":"alex@example.test","status":"pending"}`}}
		require.Equal(t, adminOrg+"/members", s.run(t, adminOrg+path, "confirm=1", 303).header.Get("Location"))
	}
}

func TestOrgAdminPermissionTargets(t *testing.T) {
	for _, tc := range []struct{ route, kind, qualifiers string }{
		{"/roles/:roleSlug", "roles", ""},
		{"/roles/:roleSlug/restore", "deleted_roles", ""},
		{"/keys/:apiKeySlug", "api_keys", ""},
		{"/members/:userSlug", "members", ""},
		{"/member-invitations/:invitationSlug/resend", "member_invitations", ""},
		{"/destinations/:destinationSlug", "alert_destinations", ""},
		{"/policies/:policySlug", "alert_policies", ""},
		{"/connections/:notification_connection_slug", "notification_connections", ""},
		{"/notifications/:notificationSlug", "notifications", ""},
		{"/sources/:dsSlug/queries/:querySlug", "queries", "datasource_slug=source"},
		{"/environments/:environmentSlug/runs/:runSlug", "runs", "environment_slug=dev"},
		{"/environments/:environmentSlug/triggers/:triggerSlug", "pipeline_triggers", "environment_slug=dev"},
		{"/creations/:creationSlug", "pipeline_creations", ""},
		{"/projects/:projectSlug/environments/:environmentSlug", "project_environments", "project_slug=ledger&environment_slug=dev"},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			expected, err := url.ParseQuery(tc.qualifiers)
			require.NoError(t, err)
			expected.Set("target_kind", tc.kind)
			if tc.kind != "project_environments" {
				expected.Set("target_slug", "selected")
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, http.MethodGet, r.Method)
				assert.Equal(t, adminAPI+"/authorization/permissions", r.URL.Path)
				assert.Equal(t, expected, r.URL.Query())
				writeJSON(w, `{"permissions":[{"resource":"roles","action":"read"},{"resource":" ","action":"update"}]}`)
			}))
			defer server.Close()
			router, err := newHandlerTestRouter(server.URL, slog.New(slog.DiscardHandler), session.NewStore())
			require.NoError(t, err)
			app := fiber.New()
			app.Get(tc.route, func(c fiber.Ctx) error {
				permissions := router.resolvePagePermissions(c, "north")
				if !permissions.Can("roles", "read") || permissions.Can("roles", "update") {
					return c.SendStatus(403)
				}
				return c.SendStatus(204)
			})
			parts := strings.Split(tc.route, "/")
			for i, part := range parts {
				switch part {
				case ":projectSlug":
					parts[i] = "ledger"
				case ":environmentSlug":
					parts[i] = "dev"
				case ":dsSlug":
					parts[i] = "source"
				default:
					if strings.HasPrefix(part, ":") {
						parts[i] = "selected"
					}
				}
			}
			res, err := app.Test(httptest.NewRequestWithContext(t.Context(), http.MethodGet, strings.Join(parts, "/"), nil))
			require.NoError(t, err)
			defer func() { _ = res.Body.Close() }()
			require.Equal(t, 204, res.StatusCode)
		})
	}
}
