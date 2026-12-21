package http

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/gofiber/fiber/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/inventorysvc"
	"github.com/Braidplane/braidplane-core/service/userssvc"
)

func TestPendingGoogleSignupValidatesStateAndRedirects(t *testing.T) {
	const identity = `{"Provider":"google","ProviderID":"fixture","Email":"alice@example.test"}`
	for _, tc := range []struct {
		name, pending string
		csrf          bool
		failure       error
		location      string
	}{
		{"missing CSRF", identity, false, nil, ""},
		{"corrupt state", "{", true, nil, "/auth/error?error=invalid_state"},
		{"duplicate email", identity, true, userssvc.ErrEmailAlreadyExists, "/auth/error?error=email_already_exists"},
		{"service failure", identity, true, xerror.Unexpected().Detail(identityServicePrivateDetail), "/auth/error?error=authentication_failed"},
		{"default return", identity, true, nil, "/workspace?return_to=%2Fdashboard"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			app, store := newTestApp(t, testServerConfig{usersService: &fakeUsersService{LoginOrCreateOIDCUserFn: func(_ context.Context, user *model.OIDCUserInfo) (*model.User, error) {
				calls++
				assert.Equal(t, "fixture", user.ProviderID)
				if tc.failure != nil {
					return nil, tc.failure
				}
				return &model.User{Slug: "alice", AuthenticationVersion: 1}, nil
			}}})
			app.Get("/_test/pending", func(c fiber.Ctx) error {
				sess, err := store.Get(c)
				if err != nil {
					return err
				}
				defer sess.Release()
				sess.Set(reqctx.SessionGoogleSignupKey, tc.pending)
				sess.Set(reqctx.SessionGoogleSignupExpiresKey, time.Now().Add(time.Minute).Unix())
				if err := sess.Save(); err != nil {
					return err
				}
				token, err := httpsecurity.EnsureCSRFToken(c, store)
				if err != nil {
					return err
				}
				return c.SendString(token)
			})
			seed, err := app.Test(httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/_test/pending", nil))
			require.NoError(t, err)
			token, err := io.ReadAll(seed.Body)
			require.NoError(t, seed.Body.Close())
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, seed.StatusCode)
			form := url.Values{}
			if tc.csrf {
				form.Set(httpsecurity.CSRFFormField, string(token))
			}
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/auth/google", strings.NewReader(form.Encode()))
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			for _, cookie := range seed.Cookies() {
				req.AddCookie(cookie)
			}
			resp, err := app.Test(req)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, resp.Body.Close()) })
			if !tc.csrf {
				require.Zero(t, calls)
				require.Equal(t, http.StatusForbidden, resp.StatusCode)
				assertErrorResponse(t, resp, apierror.CSRFInvalid())
				return
			}
			require.Equal(t, http.StatusFound, resp.StatusCode)
			require.Equal(t, "http://localhost:3000"+tc.location, resp.Header.Get("Location"))
			if tc.pending == identity {
				require.Equal(t, 1, calls)
			} else {
				require.Zero(t, calls)
			}
		})
	}
}

type failingInventoryPageReader struct {
	postgres.TransactionManager
	calls int
}

func (r *failingInventoryPageReader) RunRead(context.Context, func(context.Context, postgres.DBTX) error) error {
	r.calls++
	return xerror.Unexpected().Detail(identityServicePrivateDetail)
}

func TestInventoryPagesValidateBeforeReadAndRedactErrors(t *testing.T) {
	for _, tc := range []struct{ path, invalid, field string }{
		{"users", "users?slug=bad!", "Invalid user slug"},
		{"organizations", "organizations?cursor=bad!", "Invalid inventory cursor"},
		{"organizations/acme/projects", "organizations/bad!/projects", "Invalid organization slug"},
		{"organizations/acme/data-sources", "organizations/acme/data-sources?cursor=bad!", "Invalid inventory cursor"},
		{"organizations/acme/pipelines", "organizations/acme/pipelines?cursor=project:bad!", "Invalid inventory cursor"},
		{"organizations/acme/deployments", "organizations/acme/deployments?cursor=project:bad!:pipeline", "Invalid inventory cursor"},
	} {
		t.Run(tc.path, func(t *testing.T) {
			reads := &failingInventoryPageReader{}
			auth := allowAuthorizationService()
			srv := &server{inventoryService: inventorysvc.New(reads), authorizationService: &auth}
			app := fiber.New(fiber.Config{ErrorHandler: apierror.Middleware()})
			app.Use(patPrincipalMiddleware(false))
			api.RegisterHandlersWithOptions(app, srv, api.FiberServerOptions{HandlerMiddlewares: []api.HandlerMiddlewareFunc{RequireMappedOperation}})
			get := func(path string) *http.Response {
				resp, err := app.Test(httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/admin/inventory/"+path, nil))
				require.NoError(t, err)
				return resp
			}
			invalid := get(tc.invalid)
			defer func() { require.NoError(t, invalid.Body.Close()) }()
			require.Equal(t, http.StatusBadRequest, invalid.StatusCode)
			assertErrorResponse(t, invalid, apierror.ValidationFailed(tc.field))
			require.Zero(t, reads.calls)
			failed := get(tc.path)
			defer func() { require.NoError(t, failed.Body.Close()) }()
			assertRedactedIdentityServiceFailure(t, failed)
			require.Equal(t, 1, reads.calls)
		})
	}
}

func TestGoogleSignupDisabledRejectsBeforeRedirect(t *testing.T) {
	app, _ := newTestApp(t, testServerConfig{selfServiceRegistrationEnabled: new(false)})
	resp, err := app.Test(jsonRequest(t, http.MethodPost, "/auth/google", nil))
	require.NoError(t, err)
	defer func() { require.NoError(t, resp.Body.Close()) }()
	require.Equal(t, http.StatusForbidden, resp.StatusCode)
	result := parseResponse[apierror.ErrorResponse](t, resp)
	require.NotNil(t, result.Error)
	require.Equal(t, "SELF_SERVICE_REGISTRATION_DISABLED", result.Error.Code)
	require.Empty(t, resp.Header.Get("Location"))
}
