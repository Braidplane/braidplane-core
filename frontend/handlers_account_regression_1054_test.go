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
	patPath1054      = "/account/security/personal-access-tokens"
	keyPath1054      = "/organizations/acme-hq/security/api-keys"
	patAPI1054       = "/api/users/profile/personal-access-tokens"
	keyAPI1054       = "/api/organizations/acme-hq/api-keys"
	invitePath1054   = "/account/member-invitations/acme-hq/invite-one/"
	inviteAPI1054    = "POST /api/member-invitations/acme-hq/invite-one/"
	passwordPath1054 = "/account/security/password"
	reviewPath1054   = "/account/security/mfa/review/test-user/enable"
	failure1054      = `{"token":"private-token-1054","api_key":"private-key-1054"}`
)

type reply1054 struct {
	endpoint string
	status   int
	body     string
}

// A blank endpoint permits only the reads needed to render the form.
func checkAccount1054(t *testing.T, path, form string, reply reply1054, status int, want string) {
	t.Helper()
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		endpoint := r.Method + " " + r.URL.Path
		if endpoint == reply.endpoint {
			hits.Add(1)
			writeStatusJSON(w, reply.status, reply.body)
			return
		}
		if handleAPIKeySecurityCommonTestAPI(w, r, "admin") {
			return
		}
		switch endpoint {
		case "GET /api/organizations/acme-hq/projects":
			writeJSON(w, `{"projects":[]}`)
		case "GET /api/users/profile":
			writeJSON(w, accountUserJSON(true))
		case "GET /api/member-invitations":
			writeJSON(w, `{"invitations":[]}`)
		case "GET " + patAPI1054:
			writeJSON(w, emptyAccountPATListJSON())
		case "GET " + keyAPI1054:
			writeJSON(w, `{"api_keys":[]}`)
		case "GET /api/auth/methods":
			writeJSON(w, `{"google_sign_in_enabled":true}`)
		default:
			t.Errorf("unexpected backend request %s", endpoint)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	store := session.NewStore()
	router, err := newHandlerTestRouter(server.URL, slog.New(slog.DiscardHandler), store)
	require.NoError(t, err)
	app := fiber.New()
	registerTestSessionRoute(app, store)
	router.RegisterRoutes(app, CommunityPresentation{})
	method := http.MethodGet
	if form != "" {
		method = http.MethodPost
	}
	req := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(form))
	if !strings.HasPrefix(path, "/auth/") {
		req.Header.Set("Cookie", getAuthenticatedSessionCookie(t, app))
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	addCSRFToken(t, app, req)
	resp, err := app.Test(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	if reply.endpoint != "" {
		assert.Equal(t, int32(1), hits.Load(), reply.endpoint)
	}
	assert.Equal(t, status, resp.StatusCode)
	for _, secret := range []string{"private-token-1054", "private-key-1054", "private-password-1054", "reset-secret-1054", "external.example"} {
		assert.NotContains(t, string(body), secret)
	}
	if status == http.StatusSeeOther {
		assert.Equal(t, want, resp.Header.Get("Location"))
		return
	}
	assert.Empty(t, resp.Header.Get("Location"))
	assert.Contains(t, string(body), want)
}

func TestAccount1054MutationFailures(t *testing.T) {
	t.Parallel()
	const (
		metadata = "name=Test&description=Example&expires_at=2030-01-02T11:00"
		confirm  = "api_key_confirmation=deploy-bot"
	)
	for _, tc := range []struct{ path, form, endpoint, message string }{
		{patPath1054, metadata, "POST " + patAPI1054, "Personal access token could not be created."},
		{patPath1054 + "/developer-cli/update", metadata, "PUT " + patAPI1054 + "/developer-cli", "Personal access token could not be updated."},
		{patPath1054 + "/developer-cli/rotate", "rotate=true", "POST " + patAPI1054 + "/developer-cli/rotate", "Personal access token could not be rotated."},
		{patPath1054 + "/developer-cli/revoke", "revoke=true", "DELETE " + patAPI1054 + "/developer-cli", "Personal access token could not be revoked."},
		{patPath1054 + "/developer-cli/delete", "delete=true", "POST " + patAPI1054 + "/developer-cli/delete", "Personal access token could not be removed."},
		{keyPath1054, metadata + "&role=admin", "POST " + keyAPI1054, "API key could not be created."},
		{keyPath1054 + "/deploy-bot/update", metadata, "PUT " + keyAPI1054 + "/deploy-bot", "API key could not be updated."},
		{keyPath1054 + "/deploy-bot/rotate", confirm, "POST " + keyAPI1054 + "/deploy-bot/rotate", "API key could not be rotated."},
		{keyPath1054 + "/deploy-bot/revoke", confirm, "DELETE " + keyAPI1054 + "/deploy-bot", "API key could not be revoked."},
		{keyPath1054 + "/deploy-bot/delete", confirm, "POST " + keyAPI1054 + "/deploy-bot/delete", "API key could not be removed."},
		{invitePath1054 + "accept", "accept=true", inviteAPI1054 + "accept", "Something went wrong while accepting the invitation."},
		{invitePath1054 + "decline", "decline=true", inviteAPI1054 + "decline", "Something went wrong while declining the invitation."},
		{reviewPath1054, "confirm=true", "PATCH /api/users/profile", "Email MFA settings could not be updated."},
	} {
		t.Run(tc.path+"/conflict", func(t *testing.T) {
			checkAccount1054(t, tc.path, tc.form, reply1054{tc.endpoint, 409, failure1054}, 409, tc.message)
		})
		t.Run(tc.path+"/expired", func(t *testing.T) {
			checkAccount1054(t, tc.path, tc.form, reply1054{tc.endpoint, 401, failure1054}, 303, "/auth/login?return_to="+url.QueryEscape(tc.path))
		})
	}
}

func TestAccount1054InvalidForms(t *testing.T) {
	t.Parallel()
	const expiration = "Validation: expiration must be a valid date and time."
	for _, tc := range []struct{ path, form, message string }{
		{passwordPath1054, "current_password=", "Current password is required."},
		{passwordPath1054, "current_password=private-password-1054", "New password is required."},
		{passwordPath1054, "current_password=private-password-1054&new_password=short", "New password must be at least 8 characters."},
		{passwordPath1054, "current_password=old&new_password=private-password-1054", "Password confirmation is required."},
		{patPath1054, "slug=Bad!&name=Test", "token slug must use lowercase"},
		{patPath1054, "name=Test&expires_at=never", expiration},
		{patPath1054 + "/developer-cli/update", "name=+", "Validation: name is required."},
		{patPath1054 + "/developer-cli/update", "name=Test&expires_at=never", expiration},
		{keyPath1054, "slug=Bad!&role=admin&name=Test", "API key slug must use lowercase"},
		{keyPath1054, "role=Bad!&name=Test", "Validation: role is invalid."},
		{keyPath1054, "role=admin&name=Test&expires_at=never", expiration},
		{keyPath1054 + "/deploy-bot/update", "name=+", "Validation: name is required."},
		{keyPath1054 + "/deploy-bot/update", "name=Test&expires_at=never", expiration},
		{keyPath1054 + "/deploy-bot/delete", "api_key_confirmation=other", "type the API key slug to confirm removal."},
		{"/auth/mfa", "code=123456", "Enter the code from your email."},
		{"/auth/reset-password", "token=reset-secret-1054&password=private-password-1054", "Passwords do not match."},
		{"/auth/signup", "email=test@example.com&password=private-password-1054", "Passwords do not match."},
	} {
		t.Run(tc.path+"/"+tc.message, func(t *testing.T) { checkAccount1054(t, tc.path, tc.form, reply1054{}, 400, tc.message) })
	}
}

func TestAccount1054PageRecovery(t *testing.T) {
	t.Parallel()
	const (
		profile  = "GET /api/users/profile"
		patch    = "PATCH /api/users/profile"
		password = "current_password=old&new_password=private-password-1054&confirm_password=private-password-1054"
		change   = "PUT /api/users/profile/password"
		deletion = "POST /api/users/profile/deletion"
		security = "/organizations/acme-hq/security"
		roles    = "GET /api/organizations/acme-hq/roles"
		org      = "GET /api/organizations/acme-hq"
	)
	for _, tc := range []struct {
		name, path, form string
		reply            reply1054
		status           int
		want             string
	}{
		{"profile read", "/account", "", reply1054{profile, 503, failure1054}, 503, "Failed to load account settings (status 503)."},
		{"profile write", "/account/profile", "full_name=Test", reply1054{patch, 422, failure1054}, 422, "Failed to update profile (status 422)."},
		{"security write", "/account/security", "mfa_email_enabled=true", reply1054{patch, 403, failure1054}, 403, "Failed to update security settings (status 403)."},
		{"external login", passwordPath1054, password, reply1054{profile, 200, accountUserJSONWithLocalPassword(true, false)}, 400, "Local password sign-in is not enabled for this account."},
		{"password detail", passwordPath1054, password, reply1054{change, 400, `{"error":{"message":"Rejected","detailed_error":"Choose a different password."}}`}, 400, "Choose a different password."},
		{"password message", passwordPath1054, password, reply1054{change, 400, `{"error":{"message":"Password recently used."}}`}, 400, "Password recently used."},
		{"password fallback", passwordPath1054, password, reply1054{change, 503, failure1054}, 503, "Password could not be updated."},
		{"accept", invitePath1054 + "accept", "accept=true", reply1054{inviteAPI1054 + "accept", 200, `{"invitation":` + memberInvitationJSON("test@example.com", "accepted") + `}`}, 303, "/organizations/acme-hq"},
		{"decline", invitePath1054 + "decline", "decline=true", reply1054{inviteAPI1054 + "decline", 200, memberInvitationJSON("test@example.com", "declined")}, 200, "Invitation to acme-hq declined."},
		{"token list", "/account?tab=security", "", reply1054{"GET " + patAPI1054, 503, failure1054}, 200, "Failed to load personal access tokens."},
		{"invitation session", "/account", "", reply1054{"GET /api/member-invitations", 401, failure1054}, 303, "/auth/login?return_to=%2Faccount"},
		{"token session", "/account?tab=security", "", reply1054{"GET " + patAPI1054, 401, failure1054}, 303, "/auth/login?return_to=%2Faccount%3Ftab%3Dsecurity"},
		{"review session", reviewPath1054, "", reply1054{profile, 401, failure1054}, 303, "/auth/login?return_to=" + url.QueryEscape(reviewPath1054)},
		{"review unavailable", reviewPath1054, "", reply1054{profile, 503, failure1054}, 502, "Bad Gateway"},
		{"review invalid", reviewPath1054 + "d", "", reply1054{}, 404, "Not Found"},
		{"removal session", "/account/deletion", "confirmation=DELETE+MY+ACCOUNT", reply1054{deletion, 401, failure1054}, 303, "/auth/login?return_to=%2Faccount"},
		{"unreadable receipt", "/account/deletion", "confirmation=DELETE+MY+ACCOUNT", reply1054{deletion, 202, "{"}, 502, "We could not confirm the request outcome."},
		{"organization", security, "", reply1054{org, 503, failure1054}, 503, "Failed to load organization (status 503)."},
		{"keys", security + "?direction=next&cursor=next-page", "", reply1054{"GET " + keyAPI1054, 503, failure1054}, 503, "Something went wrong while loading API keys."},
		{"roles", security, "", reply1054{roles, 503, failure1054}, 200, "Role options are temporarily unavailable."},
	} {
		t.Run(tc.name, func(t *testing.T) { checkAccount1054(t, tc.path, tc.form, tc.reply, tc.status, tc.want) })
	}
	for _, endpoint := range []string{org, roles, "GET " + keyAPI1054} {
		t.Run(endpoint, func(t *testing.T) {
			checkAccount1054(t, security, "", reply1054{endpoint, 401, failure1054}, 303, "/auth/login?return_to="+url.QueryEscape(security))
		})
	}
}

func TestAccount1054SignIn(t *testing.T) {
	t.Parallel()
	const (
		login       = "/auth/login"
		credentials = "email=test@example.com&password=private-password-1054&return_to=https%3A%2F%2Fexternal.example"
		sessions    = "POST /api/sessions"
		mfa         = "POST /api/sessions/mfa/verify"
		challenge   = "challenge_token=challenge&code=123456"
		invalid     = `{"slug":"Bad!","authentication_version":1}`
		reset       = "token=reset-secret-1054&password=private-password-1054&confirm_password=private-password-1054"
	)
	for _, tc := range []struct {
		name, path, form string
		reply            reply1054
		status           int
		want             string
	}{
		{"external return", login, credentials, reply1054{sessions, 200, `{"slug":"test-user","authentication_version":1}`}, 303, "/dashboard"},
		{"local return", "/auth/mfa", challenge + "&return_to=%2Faccount%3Ftab%3Dsecurity", reply1054{mfa, 200, `{"slug":"test-user","authentication_version":1}`}, 303, "/account?tab=security"},
		{"missing version", login, credentials, reply1054{sessions, 200, `{"slug":"test-user"}`}, 500, "Sign in failed with status 500."},
		{"invalid slug", login, credentials, reply1054{sessions, 200, invalid}, 500, "Sign in failed with status 500."},
		{"malformed login", login, credentials, reply1054{sessions, 200, "{"}, 500, "Sign in failed with status 500."},
		{"mfa missing version", "/auth/mfa", challenge, reply1054{mfa, 200, "{}"}, 500, "Verification failed with status 500."},
		{"mfa invalid slug", "/auth/mfa", challenge, reply1054{mfa, 200, invalid}, 500, "Verification failed with status 500."},
		{"malformed mfa", "/auth/mfa", challenge, reply1054{mfa, 200, "{"}, 500, "Verification failed with status 500."},
		{"unauthorized", login, credentials, reply1054{sessions, 401, failure1054}, 401, "Invalid email or password."},
		{"fallback", login, credentials, reply1054{sessions, 503, failure1054}, 503, "Sign in failed with status 503."},
		{"limited", login, credentials, reply1054{sessions, 429, `{"error":{"message":"Please wait."}}`}, 429, "Please wait."},
		{"forgot invalid", "/auth/forgot-password", "email=invalid", reply1054{}, 400, "Email must be a valid email address."},
		{"resend invalid", "/auth/resend-verification", "email=invalid", reply1054{}, 400, "Email must be a valid email address."},
		{"forgot error", "/auth/forgot-password", "email=test@example.com", reply1054{"POST /api/auth/password/forgot", 503, failure1054}, 503, "Password reset request failed with status 503."},
		{"reset error", "/auth/reset-password", reset, reply1054{"POST /api/auth/password/reset", 503, failure1054}, 503, "Password reset failed with status 503."},
		{"signup error", "/auth/signup", credentials + "&full_name=Example&confirm_password=private-password-1054", reply1054{"POST /api/users", 409, failure1054}, 409, "Signup failed with status 409."},
		{"verify error", "/verify-email", "token=reset-secret-1054", reply1054{"POST /api/auth/email/verify", 503, failure1054}, 503, "Email verification failed with status 503."},
	} {
		t.Run(tc.name, func(t *testing.T) { checkAccount1054(t, tc.path, tc.form, tc.reply, tc.status, tc.want) })
	}
	for code, want := range map[string]string{
		"access_denied":        "Google sign-in was cancelled.",
		"email_not_verified":   "Your Google account email is not verified.",
		"email_already_exists": "An account with this email already exists.",
		"missing_code":         "Google sign-in failed.",
		"private-token-1054":   "Authentication failed.",
	} {
		t.Run(code, func(t *testing.T) {
			checkAccount1054(t, "/auth/error?error="+code+"&return_to=//external.example", "", reply1054{}, 200, want)
		})
	}
}

func TestAccount1054InvalidResourceSlugs(t *testing.T) {
	t.Parallel()
	for _, action := range []string{"update", "rotate", "revoke", "delete"} {
		t.Run("token/"+action, func(t *testing.T) {
			checkAccount1054(t, patPath1054+"/bad!/"+action, "name=Test", reply1054{}, 400, "invalid personal access token slug")
		})
		t.Run("key/"+action, func(t *testing.T) {
			checkAccount1054(t, keyPath1054+"/bad!/"+action, "name=Test", reply1054{}, 400, "invalid api key slug")
		})
	}
	for _, tc := range []struct{ path, form string }{
		{"/organizations/bad!/security", ""},
		{"/organizations/bad!/security/api-keys", "name=Test&role=admin"},
		{"/organizations/bad!/security/api-keys/deploy-bot/update", "name=Test"},
	} {
		t.Run(tc.path, func(t *testing.T) {
			checkAccount1054(t, tc.path, tc.form, reply1054{}, 400, "invalid organization slug")
		})
	}
}
