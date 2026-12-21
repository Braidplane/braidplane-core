package http

import (
	"context"
	"net/http"
	"testing"

	"github.com/gofiber/fiber/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/eventssvc"
	"github.com/Braidplane/braidplane-core/service/patssvc"
)

func TestIdentityAndEventHandlersRedactServiceErrors(t *testing.T) {
	failure := xerror.Unexpected().Detail(identityServicePrivateDetail)
	cfg := testServerConfig{
		membersService: &fakeMembersService{
			ListMembersFn: func(context.Context, slug.Slug, model.ListRequest) (model.ListResponse[model.Member], error) {
				return model.ListResponse[model.Member]{}, failure
			},
			ListMemberInvitationsFn: func(context.Context, slug.Slug, model.ListRequest) (model.ListResponse[model.MemberInvitation], error) {
				return model.ListResponse[model.MemberInvitation]{}, failure
			},
			ListMyMemberInvitationsFn: func(_ context.Context, user slug.Slug, _ model.ListRequest) (model.ListResponse[model.MemberInvitation], error) {
				assert.Equal(t, slug.Slug("alice"), user)
				return model.ListResponse[model.MemberInvitation]{}, failure
			},
			GetMemberInvitationFn: func(_ context.Context, org, id slug.Slug) (*model.MemberInvitation, error) {
				assert.Equal(t, slug.Slug("acme"), org)
				assert.Equal(t, slug.Slug("invite"), id)
				return nil, failure
			},
			CreateMemberInvitationFn: func(_ context.Context, org, user slug.Slug, _ model.EventActor, _ model.NewMemberInvitation) (*model.MemberInvitation, error) {
				assert.Equal(t, slug.Slug("acme"), org)
				assert.Equal(t, slug.Slug("alice"), user)
				return nil, failure
			},
			ResendMemberInvitationFn: func(context.Context, slug.Slug, slug.Slug, model.EventActor) (*model.MemberInvitation, error) {
				return nil, failure
			},
			AcceptMemberInvitationFn: func(_ context.Context, user slug.Slug, token string, _ model.EventActor) (*model.MemberInvitationAcceptance, error) {
				assert.Equal(t, slug.Slug("alice"), user)
				assert.Equal(t, identityServicePrivateDetail, token)
				return nil, failure
			},
			DeclineMemberInvitationFn: func(context.Context, slug.Slug, string, model.EventActor) (*model.MemberInvitation, error) {
				return nil, failure
			},
			AcceptMyMemberInvitationFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, model.EventActor) (*model.MemberInvitationAcceptance, error) {
				return nil, failure
			},
			DeclineMyMemberInvitationFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, model.EventActor) (*model.MemberInvitation, error) {
				return nil, failure
			},
		},
		rolesService: &fakeRolesService{
			ListRolesFn: func(context.Context, slug.Slug, model.ListRequest, bool, bool) (model.ListResponse[model.OrgRole], error) {
				return model.ListResponse[model.OrgRole]{}, failure
			},
			GetRoleFn: func(context.Context, slug.Slug, slug.Slug) (*model.OrgRole, error) { return nil, failure },
		},
		orgService: &fakeOrgService{
			ListOrganizationsFn: func(context.Context, slug.Slug, model.ListRequest) (model.ListResponse[model.OrganizationWithRole], error) {
				return model.ListResponse[model.OrganizationWithRole]{}, failure
			},
			GetRetentionPolicyFn: func(context.Context, slug.Slug) (model.OrganizationRetentionPolicy, error) {
				return model.OrganizationRetentionPolicy{}, failure
			},
		},
		apiKeysService: &fakeAPIKeysService{
			ListAPIKeysFn: func(context.Context, slug.Slug, *slug.Slug, model.ListRequest) (model.ListResponse[model.APIKey], error) {
				return model.ListResponse[model.APIKey]{}, failure
			},
			GetAPIKeyFn: func(context.Context, slug.Slug, slug.Slug) (*model.APIKey, error) { return nil, failure },
			CreateAPIKeyFn: func(context.Context, slug.Slug, model.EventActor, model.NewAPIKey) (*model.APIKeyWithToken, error) {
				return nil, failure
			},
		},
		patsService: &fakePATsService{
			ListPersonalAccessTokensFn: func(context.Context, slug.Slug, model.ListRequest) (model.ListResponse[model.PersonalAccessToken], error) {
				return model.ListResponse[model.PersonalAccessToken]{}, failure
			},
			GetPersonalAccessTokenFn: func(context.Context, slug.Slug, slug.Slug) (*model.PersonalAccessToken, error) { return nil, failure },
		},
		eventsService: &fakeEventsService{
			ListEventsFn: func(_ context.Context, org slug.Slug, _ eventssvc.ListEventsFilters, _ model.ListRequest) (model.ListResponse[*model.Event], error) {
				assert.Equal(t, slug.Slug("acme"), org)
				return model.ListResponse[*model.Event]{}, failure
			},
			ListSourceMetadataFn: func(context.Context, slug.Slug, eventssvc.SourceMetadataFilters) (model.EventSourceMetadataResponse, error) {
				return model.EventSourceMetadataResponse{}, failure
			},
		},
	}
	for _, route := range []string{
		"GET /organizations",
		"GET /organizations/acme/retention",
		"GET /organizations/acme/roles",
		"GET /organizations/acme/roles/viewer",
		"GET /organizations/acme/members",
		"GET /organizations/acme/member-invitations",
		"GET /organizations/acme/member-invitations/invite",
		"POST /organizations/acme/member-invitations/invite/resend",
		"POST /organizations/acme/member-invitations",
		"GET /member-invitations",
		"POST /member-invitations/accept",
		"POST /member-invitations/decline",
		"POST /member-invitations/acme/invite/accept",
		"POST /member-invitations/acme/invite/decline",
		"GET /organizations/acme/api-keys",
		"GET /organizations/acme/api-keys/deploy",
		"POST /organizations/acme/api-keys",
		"GET /users/profile/personal-access-tokens",
		"GET /users/profile/personal-access-tokens/deploy",
		"GET /organizations/acme/events",
		"GET /organizations/acme/security-audit-events",
		"GET /organizations/acme/security-audit-events/export",
		"GET /organizations/acme/alert-policy-source-metadata",
	} {
		t.Run(route, func(t *testing.T) {
			var body any
			switch route {
			case "POST /member-invitations/accept",
				"POST /member-invitations/decline":
				body = map[string]string{"token": identityServicePrivateDetail}
			case "POST /organizations/acme/member-invitations",
				"POST /organizations/acme/api-keys":
				body = map[string]string{"role": "viewer"}
			}
			resp := authenticatedIdentityRouteResponse(t, cfg, route, body)
			defer func() { require.NoError(t, resp.Body.Close()) }()
			assertRedactedIdentityServiceFailure(t, resp)
		})
	}
}

func TestAPIKeyManagerRejectsRoleMismatchAndCapabilityChanges(t *testing.T) {
	for _, tc := range []struct {
		route, role string
		body        any
	}{
		{"GET /organizations/acme/api-keys/deploy", "admin", nil},
		{"PUT /organizations/acme/api-keys/deploy", "admin", map[string]string{"name": "Renamed"}},
		{"DELETE /organizations/acme/api-keys/deploy", "admin", nil},
		{"POST /organizations/acme/api-keys/deploy/rotate", "admin", nil},
		{"PUT /organizations/acme/api-keys/deploy", "viewer", map[string]bool{"can_manage_api_keys": true}},
	} {
		t.Run(tc.route+"/"+tc.role, func(t *testing.T) {
			lookups := 0
			cfg := testServerConfig{
				middleware: []fiber.Handler{apiKeyPrincipalMiddleware(reqctx.APIKeyPrincipal{Slug: "automation", OrgSlug: "acme", Role: "viewer", CanManageAPIKeys: true})},
				apiKeysService: &fakeAPIKeysService{GetAPIKeyFn: func(_ context.Context, org, key slug.Slug) (*model.APIKey, error) {
					assert.Equal(t, slug.Slug("acme"), org)
					lookups++
					assert.Equal(t, slug.Slug("deploy"), key)
					return &model.APIKey{Slug: key, Role: slug.Slug(tc.role), Name: identityServicePrivateDetail}, nil
				}},
			}
			resp := authenticatedIdentityRouteResponse(t, cfg, tc.route, tc.body)
			defer func() { require.NoError(t, resp.Body.Close()) }()
			require.Equal(t, http.StatusForbidden, resp.StatusCode)
			require.Equal(t, 1, lookups)
			result := parseResponse[apierror.ErrorResponse](t, resp)
			require.NotNil(t, result.Error)
			require.NotContains(t, result.Error.Message, identityServicePrivateDetail)
		})
	}
}

func TestSecurityAuditExportRejectsRepeatedCursor(t *testing.T) {
	var cursors []string
	cfg := testServerConfig{eventsService: &fakeEventsService{ListEventsFn: func(_ context.Context, org slug.Slug, _ eventssvc.ListEventsFilters, req model.ListRequest) (model.ListResponse[*model.Event], error) {
		assert.Equal(t, slug.Slug("acme"), org)
		cursors = append(cursors, req.Cursor)
		next := "page-two"
		return model.ListResponse[*model.Event]{Items: []*model.Event{{Slug: "event-one", Metadata: map[string]any{"note": identityServicePrivateDetail}}}, HasMore: true, NextCursor: &next}, nil
	}}}
	resp := authenticatedIdentityRouteResponse(t, cfg, "GET /organizations/acme/security-audit-events/export", nil)
	defer func() { require.NoError(t, resp.Body.Close()) }()
	require.Equal(t, []string{"", "page-two"}, cursors)
	require.Empty(t, resp.Header.Get("Content-Disposition"))
	require.Equal(t, http.StatusInternalServerError, resp.StatusCode)
	assertErrorResponse(t, resp, apierror.InternalServerError())
}

func TestInvitationAndPermissionPrincipalErrors(t *testing.T) {
	cfg := testServerConfig{middleware: []fiber.Handler{apiKeyPrincipalMiddleware(reqctx.APIKeyPrincipal{Slug: "automation", OrgSlug: "acme", Role: "viewer"})}}
	for _, route := range []string{
		"GET /member-invitations",
		"POST /member-invitations/accept",
		"POST /member-invitations/decline",
	} {
		t.Run(route, func(t *testing.T) {
			resp := authenticatedIdentityRouteResponse(t, cfg, route, nil)
			defer func() { require.NoError(t, resp.Body.Close()) }()
			require.Equal(t, http.StatusForbidden, resp.StatusCode)
			assertErrorResponse(t, resp, apierror.UserPrincipalRequired())
		})
	}
	cfg = testServerConfig{authService: fakeAuthService{EffectivePermissionsFn: func(_ context.Context, input authorization.Input) ([]model.RolePermission, error) {
		assert.Equal(t, slug.Slug("alice"), input.UserSlug)
		assert.Equal(t, new(slug.Slug("acme")), input.OrgSlug)
		return nil, xerror.Unexpected().Detail(identityServicePrivateDetail)
	}}}
	resp := authenticatedIdentityRouteResponse(t, cfg, "GET /organizations/acme/authorization/permissions", nil)
	defer func() { require.NoError(t, resp.Body.Close()) }()
	require.Equal(t, "private, no-store", resp.Header.Get("Cache-Control"))
	assertRedactedIdentityServiceFailure(t, resp)
}

func TestBearerMiddlewareRejectsMissingTokenAndPATLookupFailure(t *testing.T) {
	for _, tc := range []struct {
		name, header string
		status       int
		want         *apierror.Error
	}{
		{"missing token", "Bearer", http.StatusUnauthorized, apierror.Unauthorized()},
		{"PAT lookup failed", "Bearer " + patssvc.TokenPrefix + "synthetic", http.StatusInternalServerError, apierror.InternalServerError()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app := fiber.New(fiber.Config{ErrorHandler: apierror.Middleware()})
			app.Use(NewBearerAuthMiddleware(fakeAPIKeyAuthenticator{}, fakePATAuthenticator{err: xerror.Unexpected().Detail(identityServicePrivateDetail)}))
			app.Get("/probe", func(c fiber.Ctx) error { return c.SendStatus(http.StatusNoContent) })
			req := jsonRequest(t, http.MethodGet, "/probe", nil)
			req.Header.Set("Authorization", tc.header)
			resp, err := app.Test(req)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, resp.Body.Close()) })
			require.Equal(t, tc.status, resp.StatusCode)
			assertErrorResponse(t, resp, tc.want)
		})
	}
}

func TestPersonalTokenMutationsScopeAndRedactFailures(t *testing.T) {
	for _, tc := range []struct {
		route string
		body  any
	}{
		{"POST /users/profile/personal-access-tokens", map[string]string{"slug": "deploy", "name": "Deploy"}},
		{"PUT /users/profile/personal-access-tokens/deploy", map[string]string{"name": "Deploy"}},
		{"DELETE /users/profile/personal-access-tokens/deploy", nil},
		{"POST /users/profile/personal-access-tokens/deploy/rotate", nil},
	} {
		t.Run(tc.route, func(t *testing.T) {
			var calls int
			reject := func(user, key slug.Slug) error {
				calls++
				assert.Equal(t, slug.Slug("alice"), user)
				assert.Equal(t, slug.Slug("deploy"), key)
				return xerror.Unexpected().Detail(identityServicePrivateDetail)
			}
			cfg := testServerConfig{patsService: &fakePATsService{
				CreatePersonalAccessTokenFn: func(_ context.Context, user slug.Slug, input model.NewPersonalAccessToken) (*model.PersonalAccessTokenWithToken, error) {
					return nil, reject(user, input.Slug)
				},
				UpdatePersonalAccessTokenFn: func(_ context.Context, user, key slug.Slug, _ model.UpdatePersonalAccessToken) (*model.PersonalAccessToken, error) {
					return nil, reject(user, key)
				},
				RevokePersonalAccessTokenFn: func(_ context.Context, user, key slug.Slug) error { return reject(user, key) },
				RotatePersonalAccessTokenFn: func(_ context.Context, user, key slug.Slug) (*model.PersonalAccessTokenWithToken, error) {
					return nil, reject(user, key)
				},
			}}
			resp := authenticatedIdentityRouteResponse(t, cfg, tc.route, tc.body)
			defer func() { require.NoError(t, resp.Body.Close()) }()
			assertRedactedIdentityServiceFailure(t, resp)
			require.Equal(t, 1, calls)
		})
	}
}

func TestCreateOrganizationRolePreservesExplicitSlug(t *testing.T) {
	cfg := testServerConfig{rolesService: &fakeRolesService{
		CreateRoleWithPermissionsFn: func(_ context.Context, org slug.Slug, actor model.EventActor, role model.NewRole, _ []model.RolePermission) (*model.OrgRole, error) {
			assert.Equal(t, slug.Slug("acme"), org)
			assert.Equal(t, model.EventActorTypeUser, actor.Type)
			assert.Equal(t, new(slug.Slug("alice")), actor.Slug)
			assert.Equal(t, slug.Slug("night-shift"), role.Slug)
			return &model.OrgRole{Slug: role.Slug, Name: role.Name}, nil
		},
	}}
	resp := authenticatedIdentityRouteResponse(t, cfg, "POST /organizations/acme/roles", map[string]string{"name": "Operators", "slug": "night-shift"})
	defer func() { require.NoError(t, resp.Body.Close()) }()
	require.Equal(t, http.StatusCreated, resp.StatusCode)
	result := parseResponse[map[string]any](t, resp)
	require.Equal(t, "night-shift", result["slug"])
	require.Equal(t, "Operators", result["name"])
}
