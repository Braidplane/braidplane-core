package notificationsvc

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	repo "github.com/Braidplane/braidplane-core/postgres/notifications"
)

func TestNotificationPageDispatchProjection(t *testing.T) {
	severity := model.NotificationSeverityCritical
	svc := newTestService(&fakeNotificationsRepo{
		listRecordsByOrganizationFn: func(_ context.Context, _ postgres.DBTX, org slug.Slug, f repo.ListRecordFilters, _ model.ListRequest) ([]*repo.Record, error) {
			require.Equal(t, slug.Slug("acme"), org)
			require.Equal(t, &severity, f.Severity)
			return []*repo.Record{{Slug: "notice", Severity: severity, DispatchSummary: []byte(`{"ops":{"status":"future","queued_at":" "},"alerts":{"status":"queued"}}`)}}, nil
		},
	})
	page, err := svc.ListNotifications(t.Context(), "acme", ListNotificationsFilters{Severity: &severity}, model.ListRequest{})
	require.NoError(t, err)
	require.Len(t, page.Items, 1)
	require.Equal(t, []model.NotificationDispatchSummary{
		{DestinationSlug: "alerts", Status: model.NotificationDispatchStatusQueued},
		{DestinationSlug: "ops", Status: model.NotificationDispatchStatusUnknown},
	}, page.Items[0].DispatchStatuses)
}

func TestNotificationPageRejectsBrokenRecords(t *testing.T) {
	failure := xerror.New(xerror.KindUnavailable, "TEST_LIST_FAILED", "list failed")
	for _, tc := range []struct {
		name    string
		row     *repo.Record
		readErr error
	}{
		{"storage", nil, failure},
		{"missing row", nil, nil},
		{"source refs", &repo.Record{SourceRefs: []byte(`{"run":1}`)}, nil},
		{"metadata", &repo.Record{SafeMetadata: []byte("[]")}, nil},
		{"summary", &repo.Record{DispatchSummary: []byte("[]")}, nil},
		{"destination", &repo.Record{DispatchSummary: []byte(`{"ops":false}`)}, nil},
		{"queue time", &repo.Record{DispatchSummary: []byte(`{"ops":{"queued_at":"yesterday"}}`)}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := newTestService(&fakeNotificationsRepo{
				listRecordsByOrganizationFn: func(context.Context, postgres.DBTX, slug.Slug, repo.ListRecordFilters, model.ListRequest) ([]*repo.Record, error) {
					return []*repo.Record{{Slug: "first"}, tc.row}, tc.readErr
				},
				findRecordBySlugFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*repo.Record, error) {
					return tc.row, tc.readErr
				},
			})
			want := tc.readErr
			if want == nil {
				want = xerror.Unexpected()
			}
			page, err := svc.ListNotifications(t.Context(), "acme", ListNotificationsFilters{}, model.ListRequest{})
			require.ErrorIs(t, err, want)
			require.Zero(t, page)
			item, err := svc.GetNotification(t.Context(), "acme", "notice")
			require.ErrorIs(t, err, want)
			require.Nil(t, item)
		})
	}
}

func TestNotificationLifecycleRejectsMissingRecords(t *testing.T) {
	for _, tc := range []struct {
		name          string
		org           slug.Slug
		readErr, want error
	}{
		{"missing tenant", "", nil, ErrInvalidInput},
		{"not found", "acme", ErrRecordNotFound, ErrRecordNotFound},
		{"empty result", "acme", nil, xerror.Unexpected()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := newTestService(&fakeNotificationsRepo{
				findRecordBySlugFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*repo.Record, error) {
					return nil, tc.readErr
				},
				acknowledgeRecordFn: func(context.Context, postgres.DBTX, repo.AcknowledgeRecordParams) (*repo.Record, error) {
					return nil, tc.readErr
				},
				resolveRecordFn: func(context.Context, postgres.DBTX, repo.ResolveRecordParams) (*repo.Record, error) {
					return nil, tc.readErr
				},
			})
			item, err := svc.GetNotification(t.Context(), tc.org, "notice")
			require.ErrorIs(t, err, tc.want)
			require.Nil(t, item)
			for _, action := range []func(context.Context, AlertManagementPrincipal, slug.Slug, slug.Slug) (*model.NotificationListItem, error){svc.AcknowledgeNotification, svc.ResolveNotification} {
				result, actionErr := action(t.Context(), testAlertPrincipal(), tc.org, "notice")
				require.ErrorIs(t, actionErr, tc.want)
				require.Nil(t, result)
			}
		})
	}
}

func TestAttemptPagesRejectInvalidScopeAndLimits(t *testing.T) {
	svc := newTestService(&fakeNotificationsRepo{})
	ctx := t.Context()
	_, err := svc.ListAlertDeliveryAttempts(ctx, "", "notice", model.ListRequest{})
	require.ErrorIs(t, err, ErrInvalidInput)
	_, err = svc.ListAlertDeliveryAttempts(ctx, "acme", "", model.ListRequest{})
	require.ErrorIs(t, err, ErrInvalidInput)
	_, err = svc.ListRecentAlertDeliveryAttemptsForRecords(ctx, "", []slug.Slug{"notice"}, 1)
	require.ErrorIs(t, err, ErrInvalidInput)
	_, err = svc.ListRecentAlertDeliveryAttemptsForRecords(ctx, "acme", []slug.Slug{"notice"}, 0)
	require.ErrorIs(t, err, ErrInvalidInput)
	items, err := svc.ListRecentAlertDeliveryAttemptsForRecords(ctx, "acme", nil, 1)
	require.NoError(t, err)
	require.Equal(t, []*model.AlertDeliveryAttempt{}, items)
}

func TestAttemptPagesDiscardPartialDiagnostics(t *testing.T) {
	failure := xerror.New(xerror.KindUnavailable, "TEST_ATTEMPT_QUERY_FAILED", "attempt query failed")
	for _, tc := range []struct {
		name          string
		row           *repo.AlertDeliveryAttempt
		readErr, want error
	}{
		{"storage", nil, failure, failure},
		{"missing attempt", nil, nil, xerror.Unexpected()},
		{"malformed metadata", &repo.AlertDeliveryAttempt{ProviderResponseMetadata: []byte("[]")}, nil, xerror.Unexpected()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := []*repo.AlertDeliveryAttempt{{Slug: "first"}, tc.row}
			r := &fakeNotificationsRepo{
				findRecordBySlugFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*repo.Record, error) {
					return &repo.Record{Slug: "notice"}, nil
				},
				listAlertDeliveryAttemptsForRecordFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug, model.ListRequest) ([]*repo.AlertDeliveryAttempt, error) {
					return rows, tc.readErr
				},
				listRecentAlertDeliveryAttemptsForRecordsFn: func(context.Context, postgres.DBTX, slug.Slug, []slug.Slug, int) ([]*repo.AlertDeliveryAttempt, error) {
					return rows, tc.readErr
				},
			}
			svc := newTestService(r)
			page, err := svc.ListAlertDeliveryAttempts(t.Context(), "acme", "notice", model.ListRequest{})
			require.ErrorIs(t, err, tc.want)
			require.Zero(t, page)
			items, err := svc.ListRecentAlertDeliveryAttemptsForRecords(t.Context(), "acme", []slug.Slug{"notice"}, 10)
			require.ErrorIs(t, err, tc.want)
			require.Nil(t, items)
		})
	}
}
