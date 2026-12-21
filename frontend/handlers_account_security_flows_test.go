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
	accountSecurityPATPath      = "/account/security/personal-access-tokens"
	orgSecurityKeyPath          = "/organizations/acme-hq/security/api-keys"
	accountSecurityPATEndpoint  = "/api/users/profile/personal-access-tokens"
	orgSecurityKeyEndpoint      = "/api/organizations/acme-hq/api-keys"
	accountInviteActionPath     = "/account/member-invitations/acme-hq/invite-one/"
	accountInviteActionEndpoint = "POST /api/member-invitations/acme-hq/invite-one/"
	accountPasswordChangePath   = "/account/security/password"
	accountMFAEnableReviewPath  = "/account/security/mfa/review/test-user/enable"
	accountErrorWithSecrets     = `{"token":"synthetic-private-token","api_key":"synthetic-private-api-key"}`
)

type accountSecurityBackendReply struct {
	endpoint string
	status   int
	body     string
}

// A blank endpoint permits only the reads needed to render the form.
func checkAccountSecurityResponse(t *testing.T, path, form string, reply accountSecurityBackendReply, status int, want string) {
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
		case "GET " + accountSecurityPATEndpoint:
			writeJSON(w, emptyAccountPATListJSON())
		case "GET " + orgSecurityKeyEndpoint:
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
	for _, secret := range []string{"synthetic-private-token", "synthetic-private-api-key", "synthetic-private-password", "synthetic-reset-secret", "external.example"} {
		assert.NotContains(t, string(body), secret)
	}
	if status == http.StatusSeeOther {
		assert.Equal(t, want, resp.Header.Get("Location"))
		return
	}
	assert.Empty(t, resp.Header.Get("Location"))
	assert.Contains(t, string(body), want)
}

func TestAccountSecurityFlows_MutationFailures(t *testing.T) {
	t.Parallel()
	const (
		metadata = "name=Test&description=Example&expires_at=2030-01-02T11:00"
		confirm  = "api_key_confirmation=deploy-bot"
	)
	for _, tc := range []struct{ path, form, endpoint, message string }{
		{accountSecurityPATPath, metadata, "POST " + accountSecurityPATEndpoint, "Personal access token could not be created."},
		{accountSecurityPATPath + "/developer-cli/update", metadata, "PUT " + accountSecurityPATEndpoint + "/developer-cli", "Personal access token could not be updated."},
		{accountSecurityPATPath + "/developer-cli/rotate", "rotate=true", "POST " + accountSecurityPATEndpoint + "/developer-cli/rotate", "Personal access token could not be rotated."},
		{accountSecurityPATPath + "/developer-cli/revoke", "revoke=true", "DELETE " + accountSecurityPATEndpoint + "/developer-cli", "Personal access token could not be revoked."},
		{accountSecurityPATPath + "/developer-cli/delete", "delete=true", "POST " + accountSecurityPATEndpoint + "/developer-cli/delete", "Personal access token could not be removed."},
		{orgSecurityKeyPath, metadata + "&role=admin", "POST " + orgSecurityKeyEndpoint, "API key could not be created."},
		{orgSecurityKeyPath + "/deploy-bot/update", metadata, "PUT " + orgSecurityKeyEndpoint + "/deploy-bot", "API key could not be updated."},
		{orgSecurityKeyPath + "/deploy-bot/rotate", confirm, "POST " + orgSecurityKeyEndpoint + "/deploy-bot/rotate", "API key could not be rotated."},
		{orgSecurityKeyPath + "/deploy-bot/revoke", confirm, "DELETE " + orgSecurityKeyEndpoint + "/deploy-bot", "API key could not be revoked."},
		{orgSecurityKeyPath + "/deploy-bot/delete", confirm, "POST " + orgSecurityKeyEndpoint + "/deploy-bot/delete", "API key could not be removed."},
		{accountInviteActionPath + "accept", "accept=true", accountInviteActionEndpoint + "accept", "Something went wrong while accepting the invitation."},
		{accountInviteActionPath + "decline", "decline=true", accountInviteActionEndpoint + "decline", "Something went wrong while declining the invitation."},
		{accountMFAEnableReviewPath, "confirm=true", "PATCH /api/users/profile", "Email MFA settings could not be updated."},
	} {
		t.Run(tc.path+"/conflict", func(t *testing.T) {
			checkAccountSecurityResponse(t, tc.path, tc.form, accountSecurityBackendReply{tc.endpoint, 409, accountErrorWithSecrets}, 409, tc.message)
		})
		t.Run(tc.path+"/expired", func(t *testing.T) {
			checkAccountSecurityResponse(t, tc.path, tc.form, accountSecurityBackendReply{tc.endpoint, 401, accountErrorWithSecrets}, 303, "/auth/login?return_to="+url.QueryEscape(tc.path))
		})
	}
}

func TestAccountSecurityFlows_InvalidForms(t *testing.T) {
	t.Parallel()
	const expiration = "Validation: expiration must be a valid date and time."
	for _, tc := range []struct{ path, form, message string }{
		{accountPasswordChangePath, "current_password=", "Current password is required."},
		{accountPasswordChangePath, "current_password=synthetic-private-password", "New password is required."},
		{accountPasswordChangePath, "current_password=synthetic-private-password&new_password=short", "New password must be at least 8 characters."},
		{accountPasswordChangePath, "current_password=old&new_password=synthetic-private-password", "Password confirmation is required."},
		{accountSecurityPATPath, "slug=Bad!&name=Test", "token slug must use lowercase"},
		{accountSecurityPATPath, "name=Test&expires_at=never", expiration},
		{accountSecurityPATPath + "/developer-cli/update", "name=+", "Validation: name is required."},
		{accountSecurityPATPath + "/developer-cli/update", "name=Test&expires_at=never", expiration},
		{orgSecurityKeyPath, "slug=Bad!&role=admin&name=Test", "API key slug must use lowercase"},
		{orgSecurityKeyPath, "role=Bad!&name=Test", "Validation: role is invalid."},
		{orgSecurityKeyPath, "role=admin&name=Test&expires_at=never", expiration},
		{orgSecurityKeyPath + "/deploy-bot/update", "name=+", "Validation: name is required."},
		{orgSecurityKeyPath + "/deploy-bot/update", "name=Test&expires_at=never", expiration},
		{orgSecurityKeyPath + "/deploy-bot/delete", "api_key_confirmation=other", "type the API key slug to confirm removal."},
		{"/auth/mfa", "code=123456", "Enter the code from your email."},
		{"/auth/reset-password", "token=synthetic-reset-secret&password=synthetic-private-password", "Passwords do not match."},
		{"/auth/signup", "email=test@example.com&password=synthetic-private-password", "Passwords do not match."},
	} {
		t.Run(tc.path+"/"+tc.message, func(t *testing.T) {
			checkAccountSecurityResponse(t, tc.path, tc.form, accountSecurityBackendReply{}, 400, tc.message)
		})
	}
}

func TestAccountSecurityFlows_PageRecovery(t *testing.T) {
	t.Parallel()
	const (
		profile  = "GET /api/users/profile"
		patch    = "PATCH /api/users/profile"
		password = "current_password=old&new_password=synthetic-private-password&confirm_password=synthetic-private-password"
		change   = "PUT /api/users/profile/password"
		deletion = "POST /api/users/profile/deletion"
		security = "/organizations/acme-hq/security"
		roles    = "GET /api/organizations/acme-hq/roles"
		org      = "GET /api/organizations/acme-hq"
	)
	for _, tc := range []struct {
		name, path, form string
		reply            accountSecurityBackendReply
		status           int
		want             string
	}{
		{"profile read", "/account", "", accountSecurityBackendReply{profile, 503, accountErrorWithSecrets}, 503, "Failed to load account settings (status 503)."},
		{"profile write", "/account/profile", "full_name=Test", accountSecurityBackendReply{patch, 422, accountErrorWithSecrets}, 422, "Failed to update profile (status 422)."},
		{"security write", "/account/security", "mfa_email_enabled=true", accountSecurityBackendReply{patch, 403, accountErrorWithSecrets}, 403, "Failed to update security settings (status 403)."},
		{"external login", accountPasswordChangePath, password, accountSecurityBackendReply{profile, 200, accountUserJSONWithLocalPassword(true, false)}, 400, "Local password sign-in is not enabled for this account."},
		{"password detail", accountPasswordChangePath, password, accountSecurityBackendReply{change, 400, `{"error":{"message":"Rejected","detailed_error":"Choose a different password."}}`}, 400, "Choose a different password."},
		{"password message", accountPasswordChangePath, password, accountSecurityBackendReply{change, 400, `{"error":{"message":"Password recently used."}}`}, 400, "Password recently used."},
		{"password fallback", accountPasswordChangePath, password, accountSecurityBackendReply{change, 503, accountErrorWithSecrets}, 503, "Password could not be updated."},
		{"accept", accountInviteActionPath + "accept", "accept=true", accountSecurityBackendReply{accountInviteActionEndpoint + "accept", 200, `{"invitation":` + memberInvitationJSON("test@example.com", "accepted") + `}`}, 303, "/organizations/acme-hq"},
		{"decline", accountInviteActionPath + "decline", "decline=true", accountSecurityBackendReply{accountInviteActionEndpoint + "decline", 200, memberInvitationJSON("test@example.com", "declined")}, 200, "Invitation to acme-hq declined."},
		{"token list", "/account?tab=security", "", accountSecurityBackendReply{"GET " + accountSecurityPATEndpoint, 503, accountErrorWithSecrets}, 200, "Failed to load personal access tokens."},
		{"invitation session", "/account", "", accountSecurityBackendReply{"GET /api/member-invitations", 401, accountErrorWithSecrets}, 303, "/auth/login?return_to=%2Faccount"},
		{"token session", "/account?tab=security", "", accountSecurityBackendReply{"GET " + accountSecurityPATEndpoint, 401, accountErrorWithSecrets}, 303, "/auth/login?return_to=%2Faccount%3Ftab%3Dsecurity"},
		{"review session", accountMFAEnableReviewPath, "", accountSecurityBackendReply{profile, 401, accountErrorWithSecrets}, 303, "/auth/login?return_to=" + url.QueryEscape(accountMFAEnableReviewPath)},
		{"review unavailable", accountMFAEnableReviewPath, "", accountSecurityBackendReply{profile, 503, accountErrorWithSecrets}, 502, "Bad Gateway"},
		{"review invalid", accountMFAEnableReviewPath + "d", "", accountSecurityBackendReply{}, 404, "Not Found"},
		{"removal session", "/account/deletion", "confirmation=DELETE+MY+ACCOUNT", accountSecurityBackendReply{deletion, 401, accountErrorWithSecrets}, 303, "/auth/login?return_to=%2Faccount"},
		{"unreadable receipt", "/account/deletion", "confirmation=DELETE+MY+ACCOUNT", accountSecurityBackendReply{deletion, 202, "{"}, 502, "We could not confirm the request outcome."},
		{"organization", security, "", accountSecurityBackendReply{org, 503, accountErrorWithSecrets}, 503, "Failed to load organization (status 503)."},
		{"keys", security + "?direction=next&cursor=next-page", "", accountSecurityBackendReply{"GET " + orgSecurityKeyEndpoint, 503, accountErrorWithSecrets}, 503, "Something went wrong while loading API keys."},
		{"roles", security, "", accountSecurityBackendReply{roles, 503, accountErrorWithSecrets}, 200, "Role options are temporarily unavailable."},
	} {
		t.Run(tc.name, func(t *testing.T) { checkAccountSecurityResponse(t, tc.path, tc.form, tc.reply, tc.status, tc.want) })
	}
	for _, endpoint := range []string{org, roles, "GET " + orgSecurityKeyEndpoint} {
		t.Run(endpoint, func(t *testing.T) {
			checkAccountSecurityResponse(t, security, "", accountSecurityBackendReply{endpoint, 401, accountErrorWithSecrets}, 303, "/auth/login?return_to="+url.QueryEscape(security))
		})
	}
}

func TestAccountSecurityFlows_SignIn(t *testing.T) {
	t.Parallel()
	const (
		login       = "/auth/login"
		credentials = "email=test@example.com&password=synthetic-private-password&return_to=https%3A%2F%2Fexternal.example"
		sessions    = "POST /api/sessions"
		mfa         = "POST /api/sessions/mfa/verify"
		challenge   = "challenge_token=challenge&code=123456"
		invalid     = `{"slug":"Bad!","authentication_version":1}`
		reset       = "token=synthetic-reset-secret&password=synthetic-private-password&confirm_password=synthetic-private-password"
	)
	for _, tc := range []struct {
		name, path, form string
		reply            accountSecurityBackendReply
		status           int
		want             string
	}{
		{"external return", login, credentials, accountSecurityBackendReply{sessions, 200, `{"slug":"test-user","authentication_version":1}`}, 303, "/dashboard"},
		{"local return", "/auth/mfa", challenge + "&return_to=%2Faccount%3Ftab%3Dsecurity", accountSecurityBackendReply{mfa, 200, `{"slug":"test-user","authentication_version":1}`}, 303, "/account?tab=security"},
		{"missing version", login, credentials, accountSecurityBackendReply{sessions, 200, `{"slug":"test-user"}`}, 500, "Sign in failed with status 500."},
		{"invalid slug", login, credentials, accountSecurityBackendReply{sessions, 200, invalid}, 500, "Sign in failed with status 500."},
		{"malformed login", login, credentials, accountSecurityBackendReply{sessions, 200, "{"}, 500, "Sign in failed with status 500."},
		{"mfa missing version", "/auth/mfa", challenge, accountSecurityBackendReply{mfa, 200, `{"slug":"test-user"}`}, 500, "Verification failed with status 500."},
		{"mfa invalid slug", "/auth/mfa", challenge, accountSecurityBackendReply{mfa, 200, invalid}, 500, "Verification failed with status 500."},
		{"malformed mfa", "/auth/mfa", challenge, accountSecurityBackendReply{mfa, 200, "{"}, 500, "Verification failed with status 500."},
		{"unauthorized", login, credentials, accountSecurityBackendReply{sessions, 401, accountErrorWithSecrets}, 401, "Invalid email or password."},
		{"fallback", login, credentials, accountSecurityBackendReply{sessions, 503, accountErrorWithSecrets}, 503, "Sign in failed with status 503."},
		{"limited", login, credentials, accountSecurityBackendReply{sessions, 429, `{"error":{"message":"Please wait."}}`}, 429, "Please wait."},
		{"forgot invalid", "/auth/forgot-password", "email=invalid", accountSecurityBackendReply{}, 400, "Email must be a valid email address."},
		{"resend invalid", "/auth/resend-verification", "email=invalid", accountSecurityBackendReply{}, 400, "Email must be a valid email address."},
		{"forgot error", "/auth/forgot-password", "email=test@example.com", accountSecurityBackendReply{"POST /api/auth/password/forgot", 503, accountErrorWithSecrets}, 503, "Password reset request failed with status 503."},
		{"reset error", "/auth/reset-password", reset, accountSecurityBackendReply{"POST /api/auth/password/reset", 503, accountErrorWithSecrets}, 503, "Password reset failed with status 503."},
		{"signup error", "/auth/signup", credentials + "&full_name=Example&confirm_password=synthetic-private-password", accountSecurityBackendReply{"POST /api/users", 409, accountErrorWithSecrets}, 409, "Signup failed with status 409."},
		{"verify error", "/verify-email", "token=synthetic-reset-secret", accountSecurityBackendReply{"POST /api/auth/email/verify", 503, accountErrorWithSecrets}, 503, "Email verification failed with status 503."},
	} {
		t.Run(tc.name, func(t *testing.T) { checkAccountSecurityResponse(t, tc.path, tc.form, tc.reply, tc.status, tc.want) })
	}
	for code, want := range map[string]string{
		"access_denied":           "Google sign-in was cancelled.",
		"email_not_verified":      "Your Google account email is not verified.",
		"email_already_exists":    "An account with this email already exists.",
		"missing_code":            "Google sign-in failed.",
		"synthetic-private-token": "Authentication failed.",
	} {
		t.Run(code, func(t *testing.T) {
			checkAccountSecurityResponse(t, "/auth/error?error="+code+"&return_to=//external.example", "", accountSecurityBackendReply{}, 200, want)
		})
	}
}

func TestAccountSecurityFlows_InvalidResourceSlugs(t *testing.T) {
	t.Parallel()
	for _, action := range []string{"update", "rotate", "revoke", "delete"} {
		t.Run("token/"+action, func(t *testing.T) {
			checkAccountSecurityResponse(t, accountSecurityPATPath+"/bad!/"+action, "name=Test", accountSecurityBackendReply{}, 400, "invalid personal access token slug")
		})
		t.Run("key/"+action, func(t *testing.T) {
			checkAccountSecurityResponse(t, orgSecurityKeyPath+"/bad!/"+action, "name=Test", accountSecurityBackendReply{}, 400, "invalid api key slug")
		})
	}
	for _, tc := range []struct{ path, form string }{
		{"/organizations/bad!/security", ""},
		{"/organizations/bad!/security/api-keys", "name=Test&role=admin"},
		{"/organizations/bad!/security/api-keys/deploy-bot/update", "name=Test"},
	} {
		t.Run(tc.path, func(t *testing.T) {
			checkAccountSecurityResponse(t, tc.path, tc.form, accountSecurityBackendReply{}, 400, "invalid organization slug")
		})
	}
}
