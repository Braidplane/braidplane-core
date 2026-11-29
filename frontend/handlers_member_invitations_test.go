package frontend

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/gofiber/fiber/v3"
	"github.com/gofiber/fiber/v3/middleware/session"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
)

func TestRouter_HandleMemberInvitationLandingPage_RequiresAuth(t *testing.T) {
	t.Parallel()

	apiServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer apiServer.Close()

	store := session.NewStore()
	router, err := newHandlerTestRouter(apiServer.URL, slog.New(slog.DiscardHandler), store)
	require.NoError(t, err)

	app := fiber.New()
	registerTestSessionRoute(app, store)
	router.RegisterRoutes(app, CommunityPresentation{})

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/member-invitations/accept?token=raw-token", nil)
	resp, err := app.Test(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()

	require.Equal(t, http.StatusSeeOther, resp.StatusCode)
	require.Equal(t, "/auth/login?return_to=%2Faccount%3Ftab%3Dinvitations", resp.Header.Get("Location"))
	require.Equal(t, "no-referrer", resp.Header.Get("Referrer-Policy"))
}

func TestRouter_ClosedSignupFromInvitationEmail(t *testing.T) {
	t.Parallel()

	const token = "synthetic-invitation"
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/auth/methods":
			writeJSON(w, `{"google_sign_in_enabled":true}`)
		case "/api/users":
			var payload map[string]string
			assert.NoError(t, json.NewDecoder(r.Body).Decode(&payload))
			assert.Equal(t, token, payload["invitation_token"])
			assert.Equal(t, "Invitee@example.com", payload["email"])
			w.WriteHeader(http.StatusAccepted)
		default:
			t.Errorf("unexpected call to %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(backend.Close)
	router, err := newHandlerTestRouter(backend.URL, slog.New(slog.DiscardHandler), session.NewStore())
	require.NoError(t, err)
	router.SetSelfServiceRegistrationEnabled(false)
	app := fiber.New()
	router.RegisterRoutes(app, CommunityPresentation{})

	emailLink := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/member-invitations/accept?token="+token, nil)
	landing, err := app.Test(emailLink)
	require.NoError(t, err)
	require.NoError(t, landing.Body.Close())
	require.Equal(t, http.StatusSeeOther, landing.StatusCode)
	require.NotContains(t, landing.Header.Get("Location"), token)
	var cookie *http.Cookie
	for _, candidate := range landing.Cookies() {
		if candidate.Name == "session_id" {
			cookie = candidate
		}
	}
	require.NotNil(t, cookie)

	login := httptest.NewRequestWithContext(t.Context(), http.MethodGet, landing.Header.Get("Location"), nil)
	login.AddCookie(cookie)
	signedOut, err := app.Test(login)
	require.NoError(t, err)
	html, err := io.ReadAll(signedOut.Body)
	require.NoError(t, err)
	require.NoError(t, signedOut.Body.Close())
	const signupURL = "/auth/signup?return_to=%2Faccount%3Ftab%3Dinvitations"
	require.Contains(t, string(html), signupURL)
	require.NotContains(t, string(html), token)

	signup := httptest.NewRequestWithContext(t.Context(), http.MethodGet, signupURL, nil)
	signup.AddCookie(cookie)
	page, err := app.Test(signup)
	require.NoError(t, err)
	html, err = io.ReadAll(page.Body)
	require.NoError(t, err)
	require.NoError(t, page.Body.Close())
	require.Contains(t, string(html), "Use the email address that received the invitation.")
	require.NotContains(t, string(html), "/api/auth/google")
	require.NotContains(t, string(html), token)

	form := url.Values{
		"full_name": {"Invitee"}, "email": {"Invitee@example.com"},
		"password": {"securepass123"}, "confirm_password": {"securepass123"},
		"return_to": {"/account?tab=invitations"},
	}
	submit := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/auth/signup", strings.NewReader(form.Encode()))
	submit.AddCookie(cookie)
	submit.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	addCSRFToken(t, app, submit)
	result, err := app.Test(submit)
	require.NoError(t, err)
	html, err = io.ReadAll(result.Body)
	require.NoError(t, err)
	require.NoError(t, result.Body.Close())
	require.Equal(t, http.StatusOK, result.StatusCode)
	require.Contains(t, string(html), "check your inbox for a verification code")
	require.NotContains(t, string(html), token)
}

func TestRouter_HandleAcceptMemberInvitationSubmit_RequiresAuthWithTokenReturn(t *testing.T) {
	t.Parallel()

	apiServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer apiServer.Close()

	router, err := newHandlerTestRouter(apiServer.URL, slog.New(slog.DiscardHandler), session.NewStore())
	require.NoError(t, err)

	app := fiber.New()
	router.RegisterRoutes(app, CommunityPresentation{})

	req := httptest.NewRequestWithContext(
		context.Background(),
		http.MethodPost,
		"/member-invitations/accept?token=raw-token",
		strings.NewReader("token=raw-token"),
	)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	addCSRFToken(t, app, req)

	resp, err := app.Test(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()

	require.Equal(t, http.StatusSeeOther, resp.StatusCode)
	require.Equal(t, "/auth/login?return_to=%2Faccount%3Ftab%3Dinvitations", resp.Header.Get("Location"))
}

func TestRouter_HandleMemberInvitationLandingPage_RendersReviewActions(t *testing.T) {
	t.Parallel()

	apiServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		if r.URL.Path == "/api/organizations" {
			writeJSON(w, `{"organizations":[],"has_more":false,"next_cursor":null,"prev_cursor":null}`)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer apiServer.Close()

	store := session.NewStore()
	router, err := newHandlerTestRouter(apiServer.URL, slog.New(slog.DiscardHandler), store)
	require.NoError(t, err)

	app := fiber.New()
	registerTestSessionRoute(app, store)
	router.RegisterRoutes(app, CommunityPresentation{})

	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/member-invitations/accept?token=raw-token", nil)
	cookie := getAuthenticatedSessionCookie(t, app)
	req.Header.Set("Cookie", cookie)
	landing, err := app.Test(req)
	require.NoError(t, err)
	require.NoError(t, landing.Body.Close())
	require.Equal(t, http.StatusSeeOther, landing.StatusCode)
	require.Equal(t, "/member-invitations/accept", landing.Header.Get("Location"))

	req = httptest.NewRequestWithContext(t.Context(), http.MethodGet, landing.Header.Get("Location"), nil)
	req.Header.Set("Cookie", cookie)
	resp, err := app.Test(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Contains(t, string(body), `action="/member-invitations/accept"`)
	require.Contains(t, string(body), `action="/member-invitations/decline"`)
	require.Contains(t, string(body), `data-destructive-confirm="Decline this member invitation? You will not join this organization."`)
	require.Contains(t, string(body), `name="invitation"`)
	require.NotContains(t, string(body), "raw-token")
	require.NotContains(t, string(body), "Invitation acceptance is currently unavailable.")
}

func TestRouter_HandleAcceptMemberInvitationSubmit_RendersAcceptedMembership(t *testing.T) {
	t.Parallel()

	apiServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/member-invitations/accept":
			assert.Equal(t, http.MethodPost, r.Method)
			var payload map[string]any
			assert.NoError(t, json.NewDecoder(r.Body).Decode(&payload))
			assert.Equal(t, "raw-token", payload["token"])
			writeJSON(
				w,
				`{"invitation":`+memberInvitationJSON("jane@example.com", "accepted")+`,"member":{"user_slug":"jane","email":"jane@example.com","role":"viewer","created_at":"2026-02-11T00:00:00Z","updated_at":"2026-02-11T00:00:00Z"}}`,
			)
		case "/api/organizations":
			assert.Equal(t, http.MethodGet, r.Method)
			writeJSON(w, `{"organizations":[],"has_more":false,"next_cursor":null,"prev_cursor":null}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer apiServer.Close()

	store := session.NewStore()
	router, err := newHandlerTestRouter(apiServer.URL, slog.New(slog.DiscardHandler), store)
	require.NoError(t, err)

	app := fiber.New()
	registerTestSessionRoute(app, store)
	router.RegisterRoutes(app, CommunityPresentation{})

	cookie := getAuthenticatedSessionCookie(t, app)
	landing := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/member-invitations/accept?token=raw-token", nil)
	landing.Header.Set("Cookie", cookie)
	redirect, err := app.Test(landing)
	require.NoError(t, err)
	require.NoError(t, redirect.Body.Close())
	require.Equal(t, http.StatusSeeOther, redirect.StatusCode)

	req := httptest.NewRequestWithContext(
		context.Background(),
		http.MethodPost,
		"/member-invitations/accept",
		strings.NewReader("invitation="+httpsecurity.HashKey("raw-token")),
	)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Cookie", cookie)
	addCSRFToken(t, app, req)

	resp, err := app.Test(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Contains(t, string(body), "Invitation accepted.")
	require.Contains(t, string(body), "Membership is active for jane@example.com.")
	require.Contains(t, string(body), `href="/organizations/acme-hq"`)
	require.NotContains(t, string(body), "raw-token")
}

func TestRouter_HandleAcceptMemberInvitationSubmit_RendersUnusableTokenState(t *testing.T) {
	t.Parallel()

	apiServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/member-invitations/accept":
			assert.Equal(t, http.MethodPost, r.Method)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"error":{"code":"MEMBER_INVITATION_NOT_FOUND","message":"member invitation not found"}}`))
		case "/api/organizations":
			assert.Equal(t, http.MethodGet, r.Method)
			writeJSON(w, `{"organizations":[],"has_more":false,"next_cursor":null,"prev_cursor":null}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer apiServer.Close()

	store := session.NewStore()
	router, err := newHandlerTestRouter(apiServer.URL, slog.New(slog.DiscardHandler), store)
	require.NoError(t, err)

	app := fiber.New()
	registerTestSessionRoute(app, store)
	router.RegisterRoutes(app, CommunityPresentation{})

	req := httptest.NewRequestWithContext(
		context.Background(),
		http.MethodPost,
		"/member-invitations/accept",
		strings.NewReader("token=raw-token"),
	)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Cookie", getAuthenticatedSessionCookie(t, app))
	addCSRFToken(t, app, req)

	resp, err := app.Test(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	require.Equal(t, http.StatusNotFound, resp.StatusCode)
	require.Contains(t, string(body), "expired, revoked, declined, already accepted")
	require.Contains(t, string(body), "backend_code=MEMBER_INVITATION_NOT_FOUND")
}

func TestRouter_HandleMemberInvitationSubmit_RendersEmailVerificationPrompt(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		frontendURL string
		apiPath     string
		wantMessage string
	}{
		{
			name:        "Accept",
			frontendURL: "/member-invitations/accept",
			apiPath:     "/api/member-invitations/accept",
			wantMessage: "Verify your email address before accepting this invitation.",
		},
		{
			name:        "Decline",
			frontendURL: "/member-invitations/decline",
			apiPath:     "/api/member-invitations/decline",
			wantMessage: "Verify your email address before declining this invitation.",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			apiServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case tt.apiPath:
					assert.Equal(t, http.MethodPost, r.Method)
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusUnauthorized)
					_, _ = w.Write([]byte(`{"error":{"code":"EMAIL_NOT_VERIFIED","message":"email not verified"}}`))
				case "/api/organizations":
					assert.Equal(t, http.MethodGet, r.Method)
					writeJSON(w, `{"organizations":[],"has_more":false,"next_cursor":null,"prev_cursor":null}`)
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			defer apiServer.Close()

			store := session.NewStore()
			router, err := newHandlerTestRouter(apiServer.URL, slog.New(slog.DiscardHandler), store)
			require.NoError(t, err)

			app := fiber.New()
			registerTestSessionRoute(app, store)
			router.RegisterRoutes(app, CommunityPresentation{})

			req := httptest.NewRequestWithContext(
				context.Background(),
				http.MethodPost,
				tt.frontendURL,
				strings.NewReader("token=raw-token"),
			)
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			req.Header.Set("Cookie", getAuthenticatedSessionCookie(t, app))
			addCSRFToken(t, app, req)

			resp, err := app.Test(req)
			require.NoError(t, err)
			defer func() { _ = resp.Body.Close() }()

			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)

			require.Equal(t, http.StatusUnauthorized, resp.StatusCode)
			require.Empty(t, resp.Header.Get("Location"))
			require.Contains(t, string(body), tt.wantMessage)
			require.Contains(t, string(body), "backend_code=EMAIL_NOT_VERIFIED")
		})
	}
}
