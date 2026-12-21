package http

import (
	"context"
	"io"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/notificationsvc"
)

const identityServicePrivateDetail = "synthetic-private-provider-detail"

func assertRedactedIdentityServiceFailure(t *testing.T, resp *http.Response) {
	t.Helper()
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusInternalServerError, resp.StatusCode, string(data))
	require.JSONEq(t, `{"error":{"code":"INTERNAL_ERROR","message":"internal error"}}`, string(data))
	require.NotContains(t, string(data), identityServicePrivateDetail)
}

func TestAlertDeletionScopesActorAndSanitizesFailures(t *testing.T) {
	for _, resource := range []string{"alert-destinations", "alert-policies"} {
		for _, fail := range []bool{false, true} {
			status := http.StatusNoContent
			if fail {
				status = http.StatusInternalServerError
			}
			t.Run(resource+"/"+http.StatusText(status), func(t *testing.T) {
				called := false
				remove := func(_ context.Context, p notificationsvc.AlertManagementPrincipal, org, target slug.Slug) error {
					called = true
					assert.Equal(t, slug.Slug("alice"), p.UserSlug)
					assert.Equal(t, slug.Slug("acme"), org)
					assert.Equal(t, slug.Slug("ops"), target)
					if fail {
						return xerror.Unexpected().Detail(identityServicePrivateDetail)
					}
					return nil
				}
				svc := &fakeNotificationsService{}
				if resource == "alert-policies" {
					svc.DeleteAlertPolicyFn = remove
				} else {
					svc.DeleteAlertDestinationFn = remove
				}
				resp := authenticatedIdentityRouteResponse(t, testServerConfig{notificationsService: svc}, "DELETE /organizations/acme/"+resource+"/ops", nil)
				defer func() { require.NoError(t, resp.Body.Close()) }()
				require.True(t, called)
				if fail {
					assertRedactedIdentityServiceFailure(t, resp)
					return
				}
				require.Equal(t, status, resp.StatusCode)
				data, err := io.ReadAll(resp.Body)
				require.NoError(t, err)
				require.Empty(t, data)
			})
		}
	}
}

func TestNotificationHandlersRedactDeliveryAndSettingsErrors(t *testing.T) {
	failure := xerror.Unexpected().Detail(identityServicePrivateDetail)
	svc := &fakeNotificationsService{
		ListNotificationsFn: func(_ context.Context, org slug.Slug, _ notificationsvc.ListNotificationsFilters, _ model.ListRequest) (model.ListResponse[*model.NotificationListItem], error) {
			assert.Equal(t, slug.Slug("acme"), org)
			return model.ListResponse[*model.NotificationListItem]{}, failure
		},
		ListAlertDeliveryAttemptsFn: func(_ context.Context, org, id slug.Slug, _ model.ListRequest) (model.ListResponse[*model.AlertDeliveryAttempt], error) {
			assert.Equal(t, slug.Slug("acme"), org)
			assert.Equal(t, slug.Slug("incident"), id)
			return model.ListResponse[*model.AlertDeliveryAttempt]{}, failure
		},
		ListRecentAlertDeliveryAttemptsForRecordsFn: func(_ context.Context, org slug.Slug, ids []slug.Slug, limit int) ([]*model.AlertDeliveryAttempt, error) {
			assert.Equal(t, slug.Slug("acme"), org)
			assert.Equal(t, []slug.Slug{"incident", "other"}, ids)
			assert.Equal(t, 5, limit)
			return nil, failure
		},
		ResolveNotificationFn: func(_ context.Context, p notificationsvc.AlertManagementPrincipal, org, id slug.Slug) (*model.NotificationListItem, error) {
			assert.Equal(t, slug.Slug("alice"), p.UserSlug)
			assert.Equal(t, slug.Slug("acme"), org)
			assert.Equal(t, slug.Slug("incident"), id)
			return nil, failure
		},
		ListAlertDestinationsFn: func(context.Context, notificationsvc.AlertManagementPrincipal, slug.Slug, model.ListRequest) (model.ListResponse[*model.AlertDestination], error) {
			return model.ListResponse[*model.AlertDestination]{}, failure
		},
		GetAlertDestinationFn: func(context.Context, notificationsvc.AlertManagementPrincipal, slug.Slug, slug.Slug) (*model.AlertDestination, error) {
			return nil, failure
		},
		CreateAlertDestinationFn: func(context.Context, notificationsvc.AlertManagementPrincipal, notificationsvc.CreateAlertDestinationParams) (*model.AlertDestination, error) {
			return nil, failure
		},
		UpdateAlertDestinationFn: func(context.Context, notificationsvc.AlertManagementPrincipal, notificationsvc.UpdateAlertDestinationParams) (*model.AlertDestination, error) {
			return nil, failure
		},
		TestAlertDestinationFn: func(context.Context, notificationsvc.AlertManagementPrincipal, notificationsvc.TestAlertDestinationParams) (*notificationsvc.AlertDestinationTestResult, error) {
			return nil, failure
		},
		ListAlertPoliciesFn: func(context.Context, notificationsvc.AlertManagementPrincipal, slug.Slug, model.ListRequest) (model.ListResponse[*model.AlertPolicy], error) {
			return model.ListResponse[*model.AlertPolicy]{}, failure
		},
		GetAlertPolicyFn: func(context.Context, notificationsvc.AlertManagementPrincipal, slug.Slug, slug.Slug) (*model.AlertPolicy, error) {
			return nil, failure
		},
		CreateAlertPolicyFn: func(context.Context, notificationsvc.AlertManagementPrincipal, notificationsvc.CreateAlertPolicyParams) (*model.AlertPolicy, error) {
			return nil, failure
		},
	}
	dest := map[string]any{"name": "Ops", "type": "email"}
	policy := map[string]any{"name": "Errors", "scope": "organization", "source_ref": "  ", "destination_slugs": []string{"ops"}}
	for _, tc := range []struct {
		route string
		body  any
	}{
		{"GET /organizations/acme/notifications", nil},
		{"GET /organizations/acme/notifications/incident/delivery-attempts", nil},
		{"GET /organizations/acme/alert-delivery-attempts?notification_slugs=incident,other,incident", nil},
		{"POST /organizations/acme/notifications/incident/resolve", nil},
		{"GET /organizations/acme/alert-destinations", nil},
		{"GET /organizations/acme/alert-destinations/ops", nil},
		{"POST /organizations/acme/alert-destinations", dest},
		{"PUT /organizations/acme/alert-destinations/ops", dest},
		{"POST /organizations/acme/alert-destinations/ops/test", nil},
		{"GET /organizations/acme/alert-policies", nil},
		{"GET /organizations/acme/alert-policies/errors", nil},
		{"POST /organizations/acme/alert-policies", policy},
		{"PUT /organizations/acme/alert-policies/errors", policy},
	} {
		t.Run(tc.route, func(t *testing.T) {
			resp := authenticatedIdentityRouteResponse(t, testServerConfig{notificationsService: svc}, tc.route, tc.body)
			defer func() { require.NoError(t, resp.Body.Close()) }()
			assertRedactedIdentityServiceFailure(t, resp)
		})
	}
}

func TestAlertPolicyUpdateRejectsUnreadableDestination(t *testing.T) {
	var checked []slug.Slug
	updated := false
	cfg := testServerConfig{
		authService: fakeAuthService{CanFn: func(_ context.Context, input authorization.Input) (bool, error) {
			assert.Equal(t, new(slug.Slug("acme")), input.OrgSlug)
			if input.Resource == model.ResourceAlertDestinations {
				assert.Equal(t, model.Read, input.Action)
				checked = append(checked, input.Target.Slug)
				return input.Target.Slug == "ops", nil
			}
			return input.Resource == model.ResourceAlertPolicies, nil
		}},
		notificationsService: &fakeNotificationsService{
			GetAlertPolicyFn: func(context.Context, notificationsvc.AlertManagementPrincipal, slug.Slug, slug.Slug) (*model.AlertPolicy, error) {
				return &model.AlertPolicy{Slug: "errors"}, nil
			},
			UpdateAlertPolicyFn: func(context.Context, notificationsvc.AlertManagementPrincipal, notificationsvc.UpdateAlertPolicyParams) (*model.AlertPolicy, error) {
				updated = true
				return &model.AlertPolicy{}, nil
			},
		},
	}
	resp := authenticatedIdentityRouteResponse(t, cfg, "PUT /organizations/acme/alert-policies/errors", map[string]any{"name": "Errors", "scope": "organization", "destination_slugs": []string{"ops", "restricted"}})
	defer func() { require.NoError(t, resp.Body.Close()) }()
	require.Equal(t, http.StatusForbidden, resp.StatusCode)
	require.Equal(t, []slug.Slug{"ops", "restricted"}, checked)
	require.False(t, updated)
}
