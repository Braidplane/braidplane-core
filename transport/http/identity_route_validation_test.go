package http

import (
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/apierror"
)

func authenticatedIdentityRouteResponse(t *testing.T, cfg testServerConfig, route string, body any) *http.Response {
	t.Helper()
	method, path, ok := strings.Cut(route, " ")
	require.True(t, ok)
	app, store := newTestApp(t, cfg)
	resp := authenticatedRequest(t, app, store, "alice", jsonRequest(t, method, path, body))
	return resp
}

func assertIdentityRouteValidationError(t *testing.T, route string, body any, field string) {
	t.Helper()
	resp := authenticatedIdentityRouteResponse(t, testServerConfig{}, route, body)
	defer func() { require.NoError(t, resp.Body.Close()) }()
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	result := parseResponse[apierror.ErrorResponse](t, resp)
	require.NotNil(t, result.Error)
	require.Equal(t, apierror.CodeValidationFailed, result.Error.Code)
	require.Contains(t, strings.ToLower(result.Error.Message), field)
}

func TestAlertPolicyCreateAndUpdateRejectInvalidSelectors(t *testing.T) {
	for _, tc := range []struct{ key, field string }{
		{"scope", "scope"},
		{"notification_type", "notification type"},
		{"severity", "severity"},
		{"lifecycle_state", "lifecycle state"},
		{"project_slug", "project slug"},
		{"environment_slug", "environment slug"},
		{"source_kind", "source kind"},
		{"source_action", "source action"},
		{"source_ref", "source ref"},
		{"destination_slugs", "destination slug"},
	} {
		t.Run(tc.key, func(t *testing.T) {
			body := map[string]any{"scope": "organization", "source_kind": "pipeline_run", "destination_slugs": []string{"ops"}}
			body[tc.key] = "bad!"
			if tc.key == "destination_slugs" {
				body[tc.key] = []string{"ops", "bad!"}
			}
			assertIdentityRouteValidationError(t, "POST /organizations/acme/alert-policies", body, tc.field)
			assertIdentityRouteValidationError(t, "PUT /organizations/acme/alert-policies/errors", body, tc.field)
		})
	}
}

func TestOrganizationHandlersRejectMalformedTenantSlug(t *testing.T) {
	// Exercise the handler checks independently of schema validation.
	for _, route := range []string{
		"GET /organizations/bad!",
		"PUT /organizations/bad!",
		"DELETE /organizations/bad!",
		"GET /organizations/bad!/retention",
		"PUT /organizations/bad!/retention",
		"GET /organizations/bad!/retention/runs",
		"GET /organizations/bad!/notifications",
		"GET /organizations/bad!/alert-delivery-attempts?notification_slugs=ops",
		"GET /organizations/bad!/alert-destinations",
		"POST /organizations/bad!/alert-destinations",
		"GET /organizations/bad!/alert-policies",
		"POST /organizations/bad!/alert-policies",
		"GET /organizations/bad!/events",
		"GET /organizations/bad!/security-audit-events",
		"GET /organizations/bad!/security-audit-events/export",
		"GET /organizations/bad!/alert-policy-source-metadata",
		"GET /organizations/bad!/roles",
		"POST /organizations/bad!/roles",
		"GET /organizations/bad!/authorization/permission-catalog",
		"GET /organizations/bad!/authorization/grants",
		"POST /organizations/bad!/authorization/grants",
		"GET /organizations/bad!/authorization/permissions",
		"GET /organizations/bad!/api-keys",
		"POST /organizations/bad!/api-keys",
		"GET /organizations/bad!/member-invitations",
		"POST /organizations/bad!/member-invitations",
		"GET /organizations/bad!/members",
		"POST /organizations/bad!/members",
		"GET /organizations/bad!/notification-connections",
		"POST /organizations/bad!/notification-connections",
		"PUT /organizations/bad!/runtime-variable-definitions/REGION",
		"DELETE /organizations/bad!/runtime-variable-definitions/REGION",
	} {
		t.Run(route, func(t *testing.T) {
			assertIdentityRouteValidationError(t, route, nil, "organization")
		})
	}
}

func TestIdentityAndAlertHandlersRejectMalformedTargetSlugs(t *testing.T) {
	for _, tc := range []struct{ route, field string }{
		{"GET /organizations/acme/notifications/bad!", "notification"},
		{"POST /organizations/acme/notifications/bad!/resolve", "notification"},
		{"GET /organizations/acme/notifications/bad!/delivery-attempts", "notification"},
		{"GET /organizations/acme/alert-destinations/bad!", "alert destination"},
		{"PUT /organizations/acme/alert-destinations/bad!", "alert destination"},
		{"DELETE /organizations/acme/alert-destinations/bad!", "alert destination"},
		{"POST /organizations/acme/alert-destinations/bad!/test", "alert destination"},
		{"GET /organizations/acme/alert-policies/bad!", "alert policy"},
		{"PUT /organizations/acme/alert-policies/bad!", "alert policy"},
		{"DELETE /organizations/acme/alert-policies/bad!", "alert policy"},
		{"GET /organizations/acme/member-invitations/bad!", "invitation"},
		{"POST /organizations/acme/member-invitations/bad!/resend", "invitation"},
		{"POST /organizations/acme/member-invitations/bad!/revoke", "invitation"},
		{"POST /member-invitations/acme/bad!/accept", "invitation"},
		{"POST /member-invitations/acme/bad!/decline", "invitation"},
		{"GET /organizations/acme/roles/bad!", "role"},
		{"PUT /organizations/acme/roles/bad!", "role"},
		{"DELETE /organizations/acme/roles/bad!", "role"},
		{"POST /organizations/acme/roles/bad!/restore", "role"},
		{"PUT /organizations/acme/members/bad!", "user"},
		{"DELETE /organizations/acme/members/bad!", "user"},
		{"GET /organizations/acme/api-keys/bad!", "key"},
		{"PUT /organizations/acme/api-keys/bad!", "key"},
		{"DELETE /organizations/acme/api-keys/bad!", "key"},
		{"POST /organizations/acme/api-keys/bad!/rotate", "key"},
		{"POST /organizations/acme/api-keys/bad!/delete", "key"},
		{"GET /users/profile/personal-access-tokens/bad!", "pat"},
		{"PUT /users/profile/personal-access-tokens/bad!", "pat"},
		{"DELETE /users/profile/personal-access-tokens/bad!", "pat"},
		{"POST /users/profile/personal-access-tokens/bad!/rotate", "pat"},
		{"POST /users/profile/personal-access-tokens/bad!/delete", "pat"},
	} {
		t.Run(tc.route, func(t *testing.T) {
			assertIdentityRouteValidationError(t, tc.route, nil, tc.field)
			if strings.Contains(tc.route, "/acme/") {
				assertIdentityRouteValidationError(t, strings.NewReplacer("/acme/", "/bad!/", "/bad!", "/valid").Replace(tc.route), nil, "organization")
			}
		})
	}
}

func TestIdentityAndAlertMutationsRejectNonObjectBodies(t *testing.T) {
	for _, route := range []string{
		"POST /organizations",
		"PUT /organizations/acme",
		"DELETE /organizations/acme",
		"PUT /organizations/acme/retention",
		"POST /organizations/acme/alert-policies",
		"PUT /organizations/acme/alert-policies/errors",
		"POST /organizations/acme/alert-destinations",
		"PUT /organizations/acme/alert-destinations/ops",
		"POST /organizations/acme/notification-connections",
		"POST /organizations/acme/authorization/grants",
		"POST /organizations/acme/member-invitations",
		"POST /member-invitations/accept",
		"POST /member-invitations/decline",
		"POST /organizations/acme/api-keys",
		"PUT /organizations/acme/api-keys/deploy",
		"POST /organizations/acme/members",
		"PUT /organizations/acme/members/bob",
		"PUT /organizations/acme/roles/viewer",
		"POST /users/profile/personal-access-tokens",
	} {
		t.Run(route, func(t *testing.T) { assertIdentityRouteValidationError(t, route, "wrong shape", "body") })
	}
}

func TestActivityAndSecurityAuditRejectInvalidFilters(t *testing.T) {
	for _, page := range []string{"events", "security-audit-events"} {
		for _, key := range []string{"actor_type", "actor_slug", "entity_type", "entity_slug", "action"} {
			t.Run(page+"/"+key, func(t *testing.T) {
				assertIdentityRouteValidationError(t, "GET /organizations/acme/"+page+"?"+key+"=bad!", nil, strings.ReplaceAll(key, "_", " "))
			})
		}
	}
}

func TestIdentityAndAlertHandlersRejectInvalidFields(t *testing.T) {
	for _, tc := range []struct {
		route string
		body  any
		field string
	}{
		{"POST /organizations", map[string]string{"slug": "bad!"}, "organization"},
		{"POST /organizations/acme/roles", map[string]string{"slug": "bad!"}, "role"},
		{"POST /organizations/acme/member-invitations", map[string]string{"role": "bad!"}, "role"},
		{"POST /organizations/acme/members", map[string]string{"user_slug": "bad!"}, "user"},
		{"POST /organizations/acme/members", map[string]string{"user_slug": "alice", "role": "bad!"}, "role"},
		{"PUT /organizations/acme/members/alice", map[string]string{"role": "bad!"}, "role"},
		{"POST /organizations/acme/api-keys", map[string]string{"role": "bad!"}, "role"},
		{"POST /organizations/acme/api-keys", map[string]string{"role": "viewer", "slug": "bad!"}, "key"},
		{"POST /users/profile/personal-access-tokens", map[string]string{"slug": "bad!"}, "pat"},
		{"PUT /users/profile/personal-access-tokens/deploy", true, "body"},
		{"PUT /users/profile/personal-access-tokens/deploy", map[string]int{"name": 1}, "body"},
		{"GET /organizations/acme/notifications?source_kind=invalid", nil, "source kind"},
		{"GET /organizations/acme/notifications?source_kind=pipeline_run&source_action=invalid", nil, "source action"},
		{"GET /organizations/acme/notifications?source_ref=bad!", nil, "source ref"},
		{"GET /organizations/acme/alert-policy-source-metadata?scope=invalid", nil, "scope"},
		{"POST /organizations/acme/alert-policies", map[string]string{"slug": "bad!"}, "policy slug"},
		{"POST /organizations/acme/alert-destinations", map[string]string{"slug": "bad!"}, "destination slug"},
		{"POST /organizations/acme/alert-destinations", map[string]string{"type": "invalid"}, "destination type"},
		{"PUT /organizations/acme/alert-destinations/ops", map[string]string{"type": "invalid"}, "destination type"},
		{"POST /organizations/acme/notification-connections", map[string]string{"provider": "unknown"}, "provider"},
		{"POST /organizations/acme/notification-connections", map[string]string{"provider": "slack", "slug": "bad!"}, "connection slug"},
		{"POST /organizations/acme/notification-connections/bad!/connect", nil, "connection slug"},
		{"POST /organizations/bad!/notification-connections/ops/disconnect", nil, "organization"},
		{"GET /organizations/acme/authorization/grants?subject_slug=bad!", nil, "subject"},
		{"PUT /organizations/acme/runtime-variable-definitions/REGION", "wrong shape", "body"},
		{"PUT /organizations/acme/runtime-variable-definitions/REGION", map[string]bool{}, "required"},
		{"PUT /organizations/acme/runtime-variable-definitions/REGION", map[string]any{"required": true, "value_type": "not-a-value-type"}, "value type"},
	} {
		t.Run(tc.route+"/"+tc.field, func(t *testing.T) { assertIdentityRouteValidationError(t, tc.route, tc.body, tc.field) })
	}
}

func TestRoleGrantRejectsInvalidSubjectsAndScopeMismatch(t *testing.T) {
	for _, tc := range []struct{ key, value, field string }{
		{"subject_kind", "invalid", "subject kind"},
		{"subject_slug", "bad!", "subject slug"},
		{"role_slug", "bad!", "role slug"},
		{"project_slug", "other", "qualifiers"},
		{"target_slug", "other", "organization target"},
		{"scope", "resource", "target kind"},
		{"scope", "project", "target"},
	} {
		t.Run(tc.field, func(t *testing.T) {
			body := map[string]string{"subject_kind": "member", "subject_slug": "alice", "role_slug": "viewer", "scope": "organization"}
			body[tc.key] = tc.value
			assertIdentityRouteValidationError(t, "POST /organizations/acme/authorization/grants", body, tc.field)
		})
	}
}

func TestEffectivePermissionTargetsAndRuntimeConfirmationsRejectInvalidInput(t *testing.T) {
	for _, tc := range []struct{ query, field string }{
		{"target_kind=projects", "kind and slug"},
		{"target_kind=projects&target_slug=bad!", "target slug"},
		{"target_kind=runtime_variable_definitions&target_slug=bad!", "runtime key"},
		{"target_kind=webhook_deliveries&target_slug=bad!", "delivery identifier"},
		{"project_slug=bad!", "target slug"},
	} {
		t.Run(tc.query, func(t *testing.T) {
			assertIdentityRouteValidationError(t, "GET /organizations/acme/authorization/permissions?"+tc.query, nil, tc.field)
		})
	}
	assertIdentityRouteValidationError(t, "PUT /organizations/acme/runtime-variable-definitions/REGION", map[string]any{"required": true, "value_type": "text", "protected_environment_confirmations": []string{"bad!"}}, "confirmation")
}
