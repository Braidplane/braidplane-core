package http

import (
	"context"
	"net/http"
	"testing"

	"github.com/gofiber/fiber/v3"
	"github.com/gofiber/fiber/v3/middleware/session"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/must"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

func TestPrepareUserEmailMFAReviewUsesSessionAccount(t *testing.T) {
	t.Parallel()
	const route = "/users/profile/mfa/review"
	for _, tc := range []struct {
		name string
		user string
		body map[string]any
		want int
	}{
		{"allowed", "alice", map[string]any{"enabled": true}, http.StatusOK},
		{"missing state", "alice", map[string]any{}, http.StatusBadRequest},
		{"denied", "bob", map[string]any{"enabled": true}, http.StatusForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app := fiber.New(fiber.Config{ErrorHandler: apierror.Middleware()})
			store := session.NewStore()
			s := &server{
				sessionStore: store,
				frontendURL:  "https://core.example.test",
				authorizationService: &fakeAuthService{CanFn: func(_ context.Context, input authorization.Input) (bool, error) {
					require.Equal(t, "prepareUserEmailMFAReview", input.Operation)
					require.Equal(t, model.ResourceProfile, input.Resource)
					require.Equal(t, model.Update, input.Action)
					require.NotNil(t, input.ResourceOwnerSlug)
					require.Equal(t, input.UserSlug, *input.ResourceOwnerSlug)
					return input.UserSlug == "alice", nil
				}},
			}
			api.RegisterHandlers(app, s)
			request := jsonRequest(t, http.MethodPost, route, tc.body)
			response := authenticatedRequest(t, app, store, must.Slug(tc.user), request)
			require.Equal(t, tc.want, response.StatusCode)
			if tc.want == http.StatusOK {
				require.Equal(t, "no-store", response.Header.Get("Cache-Control"))
				assertResponse(t, response, api.UserEmailMFAReview{ReviewUrl: "https://core.example.test/account/security/mfa/review/alice/enable"})
			}
			require.NoError(t, response.Body.Close())
		})
	}
}
