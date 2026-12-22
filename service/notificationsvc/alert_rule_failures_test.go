package notificationsvc

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	repo "github.com/Braidplane/braidplane-core/postgres/notifications"
)

func TestAlertRulePagesDiscardPartialResults(t *testing.T) {
	failure := xerror.New(xerror.KindUnavailable, "TEST_READ_FAILED", "read failed")
	for _, tc := range []struct {
		name          string
		readErr, want error
	}{
		{"storage unavailable", failure, failure},
		{"invalid persisted row", nil, xerror.Unexpected()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := newTestService(&fakeNotificationsRepo{
				listAlertDestinationsByOrganizationFn: func(context.Context, postgres.DBTX, slug.Slug, model.ListRequest) ([]*repo.AlertDestination, error) {
					return []*repo.AlertDestination{{Slug: "ops"}, {NonSecretConfig: []byte("[]")}}, tc.readErr
				},
				listAlertPoliciesByOrganizationFn: func(context.Context, postgres.DBTX, slug.Slug, model.ListRequest) ([]*repo.AlertPolicy, error) {
					return []*repo.AlertPolicy{{Slug: "critical"}, nil}, tc.readErr
				},
			})
			destinations, err := svc.ListAlertDestinations(t.Context(), testAlertPrincipal(), "acme", model.ListRequest{})
			require.ErrorIs(t, err, tc.want)
			require.Zero(t, destinations)
			policies, err := svc.ListAlertPolicies(t.Context(), testAlertPrincipal(), "acme", model.ListRequest{})
			require.ErrorIs(t, err, tc.want)
			require.Zero(t, policies)
		})
	}
}

func TestAlertRuleDeletionRequiresSnapshotAndSuccessfulDelete(t *testing.T) {
	ctx, p := t.Context(), testAlertPrincipal()
	failure := xerror.New(xerror.KindUnavailable, "TEST_DELETE_REFUSED", "delete refused")
	var deletes int
	events := &fakeNotificationEventRecorder{}
	r := &fakeNotificationsRepo{
		findAlertDestinationBySlugFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*repo.AlertDestination, error) {
			return nil, ErrDestinationNotFound
		},
		findAlertPolicyBySlugFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*repo.AlertPolicy, error) {
			return nil, ErrAlertPolicyNotFound
		},
		deleteAlertDestinationFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) error { deletes++; return failure },
		deleteAlertPolicyFn:      func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) error { deletes++; return failure },
	}
	svc := newTestServiceWithEventProducer(r, testutil.FakeClock{}, &fakeNotificationDeliveryProducer{}, &testutil.FakeEmailProducer{}, events)
	_, err := svc.GetAlertDestination(ctx, p, "acme", "ops")
	require.ErrorIs(t, err, ErrDestinationNotFound)
	_, err = svc.GetAlertPolicy(ctx, p, "acme", "critical")
	require.ErrorIs(t, err, ErrAlertPolicyNotFound)
	require.ErrorIs(t, svc.DeleteAlertDestination(ctx, p, "acme", "ops"), ErrDestinationNotFound)
	require.ErrorIs(t, svc.DeleteAlertPolicy(ctx, p, "acme", "critical"), ErrAlertPolicyNotFound)
	require.Zero(t, deletes)
	r.findAlertDestinationBySlugFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*repo.AlertDestination, error) {
		return &repo.AlertDestination{Slug: "ops"}, nil
	}
	r.findAlertPolicyBySlugFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*repo.AlertPolicy, error) {
		return &repo.AlertPolicy{Slug: "critical"}, nil
	}
	require.ErrorIs(t, svc.DeleteAlertDestination(ctx, p, "acme", "ops"), failure)
	require.ErrorIs(t, svc.DeleteAlertPolicy(ctx, p, "acme", "critical"), failure)
	require.Equal(t, 2, deletes)
	require.Empty(t, events.calls)
}

func TestAlertRuleWritesRequireBindingsAndAudit(t *testing.T) {
	ctx, p := t.Context(), testAlertPrincipal()
	auditErr := xerror.New(xerror.KindUnavailable, "TEST_AUDIT_UNAVAILABLE", "audit unavailable")
	events := &fakeNotificationEventRecorder{requiredErr: auditErr}
	r := &fakeNotificationsRepo{}
	svc := newTestServiceWithEventProducer(r, testutil.FakeClock{}, &fakeNotificationDeliveryProducer{}, &testutil.FakeEmailProducer{}, events)
	_, err := svc.TestAlertDestination(ctx, p, TestAlertDestinationParams{OrgSlug: "acme"})
	require.ErrorIs(t, err, ErrInvalidInput)
	_, err = svc.UpdateAlertPolicy(ctx, p, UpdateAlertPolicyParams{})
	require.ErrorIs(t, err, ErrInvalidInput)
	_, err = svc.UpdateAlertDestination(ctx, p, UpdateAlertDestinationParams{})
	require.ErrorIs(t, err, ErrInvalidInput)
	dest := UpdateAlertDestinationParams{
		OrgSlug:         "acme",
		Slug:            "ops",
		Name:            "Ops",
		Type:            model.AlertDestinationTypeEmail,
		NonSecretConfig: map[string]any{"recipients": []string{"ops@example.com"}, "api-key": "synthetic"},
	}
	_, err = svc.UpdateAlertDestination(ctx, p, dest)
	require.ErrorIs(t, err, ErrInvalidInput)
	delete(dest.NonSecretConfig, "api-key")
	var row *repo.AlertDestination
	var writeErr error = ErrDestinationNotFound
	r.updateAlertDestinationFn = func(context.Context, postgres.DBTX, repo.UpdateAlertDestinationParams) (*repo.AlertDestination, error) {
		return row, writeErr
	}
	_, err = svc.UpdateAlertDestination(ctx, p, dest)
	require.ErrorIs(t, err, ErrDestinationNotFound)
	writeErr = nil
	_, err = svc.UpdateAlertDestination(ctx, p, dest)
	require.ErrorIs(t, err, xerror.Unexpected())
	require.Empty(t, events.calls)
	row = &repo.AlertDestination{Slug: "ops", Type: dest.Type}
	updated, err := svc.UpdateAlertDestination(ctx, p, dest)
	require.ErrorIs(t, err, auditErr)
	require.Nil(t, updated)

	policy := CreateAlertPolicyParams{
		OrgSlug:          "acme",
		Slug:             "critical",
		Name:             "Critical",
		Scope:            model.AlertPolicyScopeOrganization,
		Severity:         testNotificationSeverityPtr(model.NotificationSeverityCritical),
		DestinationSlugs: []slug.Slug{"ops"},
	}
	r.createAlertPolicyFn = func(context.Context, postgres.DBTX, repo.CreateAlertPolicyParams) (*repo.AlertPolicy, error) {
		return &repo.AlertPolicy{Slug: policy.Slug, Scope: policy.Scope}, nil
	}
	r.bindAlertPolicyDestinationFn = func(context.Context, postgres.DBTX, repo.BindAlertPolicyDestinationParams) error {
		return ErrDestinationNotFound
	}
	_, err = svc.CreateAlertPolicy(ctx, p, policy)
	require.ErrorIs(t, err, ErrDestinationNotFound)
	r.bindAlertPolicyDestinationFn = func(context.Context, postgres.DBTX, repo.BindAlertPolicyDestinationParams) error { return nil }
	created, err := svc.CreateAlertPolicy(ctx, p, policy)
	require.ErrorIs(t, err, auditErr)
	require.Nil(t, created)
	r.updateAlertPolicyFn = func(context.Context, postgres.DBTX, repo.UpdateAlertPolicyParams) (*repo.AlertPolicy, error) {
		return &repo.AlertPolicy{Slug: policy.Slug, Scope: policy.Scope}, nil
	}
	r.clearAlertPolicyDestinationsFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) error { return nil }
	changed, err := svc.UpdateAlertPolicy(ctx, p, UpdateAlertPolicyParams{
		OrgSlug:          policy.OrgSlug,
		Slug:             policy.Slug,
		Name:             policy.Name,
		Scope:            policy.Scope,
		Severity:         policy.Severity,
		DestinationSlugs: policy.DestinationSlugs,
		Enabled:          true,
	})
	require.ErrorIs(t, err, auditErr)
	require.Nil(t, changed)
}
