package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func runMembershipProjectCommand(t *testing.T, server, command string) (string, error) {
	t.Helper()
	t.Setenv("BRAIDPLANE_PAT", "")
	stdout, _, err := runCLIForEnvironmentTest(t, server, append([]string{"braidplane"}, strings.Fields(command)...))
	return stdout, err
}

func TestMembershipAndProjectRequestContracts(t *testing.T) {
	const org = "/organizations/acme"
	const pat = " --pat xto_pat_test"
	const page = " --limit 7 --cursor a+b --direction prev --order desc --sort-by "
	const query = "?cursor=a%2Bb&direction=prev&limit=7&order=desc&sort_by="
	const roles = org + "/roles"
	const invites = org + "/member-invitations"
	const members = org + "/members"
	for _, tc := range []struct {
		command, method, target, body string
		status                        int
		response                      string
	}{
		{"member list" + page + "member_email", "GET", members + query + "member_email", "", 200, `{"members":[],"has_more":true,"next_cursor":"more"}`},
		{"member add sam --role analyst", "POST", members, `{"user_slug":"sam","role":"analyst"}`, 201, `{"email":"sam@example.test","user_slug":"sam","role":"analyst"}`},
		{"member update sam --role editor", "PUT", members + "/sam", `{"role":"editor"}`, 204, ""},
		{"member remove sam", "DELETE", members + "/sam", "", 204, ""},
		{"invitation list --status pending" + page + "invitation_created_at", "GET", invites + query + "invitation_created_at&status=pending", "", 200, `{"invitations":[],"has_more":false}`},
		{"invitation get invite-a", "GET", invites + "/invite-a", "", 200, `{"slug":"invite-a","email":"sam@example.test","status":"pending"}`},
		{"invitation resend invite-a", "POST", invites + "/invite-a/resend", "", 200, `{"slug":"invite-a","email":"sam@example.test"}`},
		{"invitation revoke invite-a", "POST", invites + "/invite-a/revoke", "", 200, `{"slug":"invite-a","email":"sam@example.test","status":"revoked"}`},
		{"invitation mine list" + pat + page + "invitation_email", "GET", "/member-invitations" + query + "invitation_email", "", 200, `{"invitations":[],"has_more":false}`},
		{"invitation mine accept beta invite-b" + pat, "POST", "/member-invitations/beta/invite-b/accept", "", 200, `{"invitation":{"email":"sam@example.test","slug":"invite-b","organization_slug":"beta"},"member":{"email":"sam@example.test","user_slug":"sam"}}`},
		{"invitation mine decline beta invite-c" + pat, "POST", "/member-invitations/beta/invite-c/decline", "", 200, `{"slug":"invite-c","email":"sam@example.test","status":"declined"}`},
		{"role list --only-archived" + page + "role_updated_at", "GET", roles + query + "role_updated_at&only_deleted=true", "", 200, `{"roles":[],"has_more":false}`},
		{"role list --include-archived", "GET", roles + "?include_deleted=true", "", 200, `{"roles":[],"has_more":true,"next_cursor":"older"}`},
		{"role get analyst", "GET", roles + "/analyst", "", 200, `{"slug":"analyst","name":"Analysts"}`},
		{"role update analyst --name Reviewers --permission members:read,projects:read", "PUT", roles + "/analyst", `{"name":"Reviewers","permissions":[{"resource":"members","action":"read"},{"resource":"projects","action":"read"}]}`, 204, ""},
		{"role archive analyst", "DELETE", roles + "/analyst", "", 204, ""},
		{"role restore analyst", "POST", roles + "/analyst/restore", "", 204, ""},
		{"organization list" + pat + page + "organization_name", "GET", "/organizations" + query + "organization_name", "", 200, `{"organizations":[],"has_more":false}`},
		{"organization create --name Beta --slug beta" + pat, "POST", "/organizations", `{"name":"Beta","slug":"beta"}`, 201, `{"slug":"beta","name":"Beta"}`},
		{"organization get", "GET", org, "", 200, `{"slug":"acme","name":"Acme"}`},
		{"organization update --name AcmeTwo", "PUT", org, `{"name":"AcmeTwo"}`, 204, ""},
		{"environment create --name Live --protected --color blue", "POST", org + "/environments", `{"name":"Live","protected":true,"color":"blue"}`, 201, `{"slug":"live","protected":true}`},
		{"environment secret list --environment live --limit 4 --cursor key --direction prev --order asc", "GET", org + "/environments/live/secrets?cursor=key&direction=prev&limit=4&order=asc", "", 200, `{"environment_secrets":[],"has_more":false}`},
		{"project-environment enable stage --project reports", "PUT", org + "/projects/reports/environments/stage", `{}`, 200, `{"environment_slug":"stage","is_default":false}`},
	} {
		t.Run(tc.command, func(t *testing.T) {
			checkMembershipProjectAPIFailures(t, tc.command, tc.status)
			target, err := url.Parse("/api" + tc.target)
			require.NoError(t, err)
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				assert.Equal(t, tc.method, r.Method)
				assert.Equal(t, target.Path, r.URL.Path)
				assert.Equal(t, target.Query(), r.URL.Query())
				if strings.Contains(tc.command, pat) {
					assert.Equal(t, "Bearer xto_pat_test", r.Header.Get("Authorization"))
				}
				body, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				if tc.body != "" {
					assert.JSONEq(t, tc.body, string(body))
				} else {
					assert.Empty(t, body)
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.response)
			}))
			defer server.Close()
			stdout, err := runMembershipProjectCommand(t, server.URL, tc.command)
			require.NoError(t, err)
			require.EqualValues(t, 1, calls.Load())
			if tc.response == "" {
				require.Empty(t, stdout)
				return
			}
			var got, want map[string]any
			require.NoError(t, json.Unmarshal([]byte(stdout), &got))
			require.NoError(t, json.Unmarshal([]byte(tc.response), &want))
			// Typed responses also print unset fields. Check all populated fields.
			for key, value := range want {
				if nested, ok := value.(map[string]any); ok {
					require.Subset(t, got[key], nested)
				} else {
					require.Equal(t, value, got[key], key)
				}
			}
		})
	}
}

func TestMembershipAndProjectAPIFailures(t *testing.T) {
	const project = " --project reports"
	const pipeline = project + " --pipeline sync"
	const env = " --environment stage"
	const ref = pipeline + " --name Orders --data-source-type postgres --capability pipeline_source"
	for _, tc := range []struct {
		command string
		status  int
	}{
		{"role grant list", 200},
		{"role grant assign --subject-kind member --subject sam --role analyst --scope project --target reports --pat xto_pat_test", 201},
		{"role grant revoke grant-a --pat xto_pat_test", 204},
		{"role create --name Analysts --permission members:read", 201},
		{"invitation create --email sam@example.test --role analyst", 201},
		{"environment list", 200},
		{"environment get stage", 200},
		{"environment delete stage --delete-reason retired", 204},
		{"project-environment list" + project, 200},
		{"project-environment disable stage" + project, 204},
		{"environment var list" + env, 200},
		{"environment var get region" + env, 200},
		{"environment var upsert region --type text --value west" + env, 200},
		{"environment var delete region" + env, 204},
		{"environment secret get TOKEN" + env, 200},
		{"environment secret upsert TOKEN --value synthetic-value" + env, 200},
		{"environment secret delete TOKEN" + env, 204},
		{"data-source-ref list" + project, 200},
		{"data-source-ref get orders" + pipeline, 200},
		{"data-source-ref create" + ref, 201},
		{"data-source-ref update orders" + ref, 200},
		{"data-source-ref delete orders" + pipeline, 204},
		{"data-source-binding list" + project + env, 200},
		{"data-source-binding get orders" + pipeline + env, 200},
		{"data-source-binding upsert orders --data-source warehouse" + pipeline + env, 200},
		{"data-source-binding delete orders" + pipeline + env, 204},
		{"project repository get reports", 200},
		{"project repository get reports --setup repo-old", 200},
		{"project repository abandon reports --setup repo-old --preserve-resources", 200},
		{"project repository create reports --provider gitlab --owner sam --repository-name jobs --create-private-repository", 200},
		{"project list", 200},
		{"project get reports", 200},
		{"project create --name Reports", 201},
		{"project update reports --name Reports", 200},
		{"project delete reports", 204},
		{"project pipeline-backend set reports --data-source repo --tracked-branch main --mode adopt_existing", 200},
	} {
		t.Run(tc.command, func(t *testing.T) { checkMembershipProjectAPIFailures(t, tc.command, tc.status) })
	}
}

func checkMembershipProjectAPIFailures(t *testing.T, command string, status int) {
	t.Helper()
	for _, failure := range []struct {
		name                    string
		code                    int
		contentType, body, want string
	}{
		{"denied", 403, "application/json", `{"error":{"message":"Access denied for this target"}}`, "Access denied for this target"},
		{"missing", status, "text/plain", "no payload", "missing"},
		{"malformed", status, "application/json", "{", "unexpected end of JSON input"},
	} {
		if status == http.StatusNoContent && failure.code == status {
			continue
		}
		t.Run(failure.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", failure.contentType)
				w.WriteHeader(failure.code)
				_, _ = io.WriteString(w, failure.body)
			}))
			defer server.Close()
			stdout, err := runMembershipProjectCommand(t, server.URL, command)
			require.ErrorContains(t, err, failure.want)
			require.Empty(t, stdout)
			require.NotContains(t, err.Error(), "synthetic-value")
		})
	}
}

func TestMembershipAndProjectFlagsRejectedBeforeHTTP(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
	}))
	defer server.Close()
	for _, tc := range []struct{ command, want string }{
		{"member list --limit 101", "limit must"},
		{"role list --sort-by member_email", "unsupported sort-by"},
		{"organization list --order random", "order must"},
		{"invitation list --direction back", "direction must"},
		{"invitation list --status invalid", "unsupported invitation status"},
		{"invitation mine list --sort-by role_name", "unsupported sort-by"},
		{"role update analyst --name Analysts --permission :read", "resource:action"},
		{"role create --name Analysts --permission members", "resource:action"},
		{"role grant assign --subject-kind member --subject sam --role analyst --scope project", "require --target"},
		{"role grant assign --subject-kind invalid --subject sam --role analyst --scope project --target reports", "subject-kind must"},
		{"role grant assign --subject-kind member --subject sam --role analyst --scope project --target reports --target-kind pipeline", "only to resource scope"},
		{"role grant assign --subject-kind member --subject sam --role analyst --scope project --target reports --parent orders", "only to resource scope"},
		{"role grant list --direction back", "direction must"},
		{"project list --limit=-1", "limit must"},
		{"project pipeline-backend set reports --data-source repo --tracked-branch main --mode create_from_template", "provider-owner and repository-name"},
		{"environment list --limit=-1", "limit must"},
		{"environment list --direction back", "direction must"},
		{"project-environment list --project reports --limit=-1", "limit must"},
		{"project-environment list --project reports --direction back", "direction must"},
		{"environment var list --environment stage --direction back", "direction must"},
		{"environment var list --environment stage --limit=-1", "limit must"},
		{"environment secret list --environment stage --limit 101", "limit must"},
		{"environment secret list --environment stage --direction back", "direction must"},
		{"environment secret list --environment stage --order random", "order must"},
		{"environment secret upsert TOKEN --environment stage --value a --value-file ignored", "only one"},
		{"data-source-ref create --project reports --pipeline sync --name Orders --data-source-type invalid --capability pipeline_source", "data-source-type is invalid"},
		{"data-source-ref update orders --project reports --pipeline sync --name Orders --data-source-type postgres --capability unknown", "capability must"},
	} {
		t.Run(tc.command, func(t *testing.T) {
			stdout, err := runMembershipProjectCommand(t, server.URL, tc.command)
			require.ErrorContains(t, err, tc.want)
			require.Empty(t, stdout)
		})
	}
}

func TestEnvironmentUpdateProtectionTransitions(t *testing.T) {
	for _, tc := range []struct {
		flags           string
		current         bool
		body, wantError string
	}{
		{"--protected --color amber", false, `{"name":"Stage","protected":true,"color":"amber"}`, ""},
		{"--unprotected --confirm-environment stage", true, `{"name":"Stage","protected":false,"color":"blue","protected_environment_confirmation":"stage"}`, ""},
		{"--protected --unprotected", false, "", "only one"},
		{"--color invalid", true, "", "environment color must"},
	} {
		t.Run(tc.flags, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "/api/organizations/acme/environments/stage", r.URL.Path)
				w.Header().Set("Content-Type", "application/json")
				switch calls.Add(1) {
				case 1:
					assert.Equal(t, http.MethodGet, r.Method)
					assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"slug": "stage", "protected": tc.current, "color": "blue"}))
				case 2:
					assert.Equal(t, http.MethodPut, r.Method)
					body, err := io.ReadAll(r.Body)
					assert.NoError(t, err)
					assert.JSONEq(t, tc.body, string(body))
					_, _ = w.Write(body)
				default:
					t.Error("unexpected extra request")
				}
			}))
			defer server.Close()
			stdout, err := runMembershipProjectCommand(t, server.URL, "environment update stage --name Stage "+tc.flags)
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				require.Empty(t, stdout)
				require.EqualValues(t, 1, calls.Load())
				return
			}
			require.NoError(t, err)
			require.EqualValues(t, 2, calls.Load())
			var result struct {
				Protected *bool `json:"protected"`
			}
			require.NoError(t, json.Unmarshal([]byte(stdout), &result))
			require.NotNil(t, result.Protected)
			require.Equal(t, !tc.current, *result.Protected)
		})
	}
}
