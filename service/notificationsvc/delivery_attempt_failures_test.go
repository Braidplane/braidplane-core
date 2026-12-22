package notificationsvc

import (
	"context"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	repo "github.com/Braidplane/braidplane-core/postgres/notifications"
)

func TestDeliveryAttemptRejectsUnsafeDiagnostics(t *testing.T) {
	svc := newTestService(&fakeNotificationsRepo{})
	ctx := t.Context()
	for _, tc := range []struct {
		name     string
		attempt  int
		metadata map[string]any
	}{
		{"no provider attempt", 0, nil},
		{"nested credential", 1, map[string]any{"responses": map[int]any{1: map[string]string{"apiKey": "synthetic"}}}},
		{"nonfinite duration", 1, map[string]any{"duration": math.Inf(1)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := svc.MarkAlertDeliveryAttemptSent(ctx, MarkAlertDeliveryAttemptSentParams{
				OrgSlug:                  "acme",
				AttemptSlug:              "delivery",
				ProviderAttempt:          tc.attempt,
				ProviderResponseMetadata: tc.metadata,
			})
			require.ErrorIs(t, err, ErrInvalidInput)
			err = svc.MarkAlertDeliveryAttemptFailed(ctx, MarkAlertDeliveryAttemptFailedParams{
				OrgSlug:                  "acme",
				AttemptSlug:              "delivery",
				ProviderAttempt:          tc.attempt,
				ProviderResponseMetadata: tc.metadata,
			})
			require.ErrorIs(t, err, ErrInvalidInput)
		})
	}
}

func TestDeliveryAttemptReturnsPersistenceFailures(t *testing.T) {
	failure := xerror.New(xerror.KindUnavailable, "TEST_WRITE_FAILED", "write failed")
	svc := newTestService(&fakeNotificationsRepo{
		markAlertDeliveryAttemptSentFn: func(_ context.Context, _ postgres.DBTX, p repo.MarkAlertDeliveryAttemptSentParams) (*repo.AlertDeliveryAttempt, error) {
			require.Equal(t, "completed", p.JobState)
			require.Equal(t, 2, p.ProviderAttempt)
			require.Equal(t, slug.Slug("delivery"), p.AttemptSlug)
			require.JSONEq(t, `{"receipt":null}`, string(p.ProviderResponseMetadata))
			return nil, failure
		},
		markAlertDeliveryAttemptFailedFn: func(_ context.Context, _ postgres.DBTX, p repo.MarkAlertDeliveryAttemptFailedParams) (*repo.AlertDeliveryAttempt, error) {
			require.Equal(t, "failed", p.JobState)
			require.Equal(t, 2, p.ProviderAttempt)
			require.Equal(t, slug.Slug("delivery"), p.AttemptSlug)
			require.Equal(t, testStringPtr("timeout"), p.ErrorCategory)
			require.Nil(t, p.ErrorMessage)
			return nil, failure
		},
	})
	err := svc.MarkAlertDeliveryAttemptSent(t.Context(), MarkAlertDeliveryAttemptSentParams{
		OrgSlug:                  "acme",
		AttemptSlug:              "delivery",
		ProviderAttempt:          2,
		ProviderResponseMetadata: map[string]any{"receipt": nil},
	})
	require.ErrorIs(t, err, failure)
	err = svc.MarkAlertDeliveryAttemptFailed(t.Context(), MarkAlertDeliveryAttemptFailedParams{
		OrgSlug:         "acme",
		AttemptSlug:     "delivery",
		ProviderAttempt: 2,
		ErrorCategory:   " timeout ",
		ErrorMessage:    " ",
	})
	require.ErrorIs(t, err, failure)
}

func TestConnectionAttemptTerminalDiagnostics(t *testing.T) {
	for _, tc := range []struct {
		name, config      string
		attempt           int
		category, message string
	}{
		{"missing connection", "{}", 1, "invalid_configuration", "Notification connection configuration is invalid"},
		{"malformed configuration", "[", 2, "invalid_configuration", "Notification connection configuration is invalid"},
		{"missing provider", `{"connection_slug":"ops"}`, 3, "provider_not_configured", "Notification provider is not configured"},
		{"past retry limit", `{"connection_slug":"ops"}`, 11, "retry_exhausted", "Notification delivery retry limit reached"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var writes []repo.FinishConnectionDeliveryParams
			r := &fakeNotificationsRepo{
				claimConnectionDeliveryFn: func(context.Context, postgres.DBTX, repo.ClaimConnectionDeliveryParams) (repo.ConnectionDeliveryClaim, error) {
					return repo.ConnectionDeliveryClaim{Acquired: true, Slug: "delivery", ProviderAttempt: tc.attempt}, nil
				},
				finishConnectionDeliveryFn: func(_ context.Context, _ postgres.DBTX, p repo.FinishConnectionDeliveryParams) error {
					writes = append(writes, p)
					return nil
				},
			}
			svc := newTestService(r).(*service)
			if tc.attempt > 10 {
				svc.connectionProviders[model.AlertDestinationTypeSlack] = connectionProviderFunc(func(context.Context, slug.Slug, slug.Slug, string) error {
					t.Fatal("exhausted delivery must not send")
					return nil
				})
			}
			err := svc.deliverConnectionNotification(t.Context(), &repo.DeliveryWork{
				OrgSlug:         "acme",
				RecordSlug:      "notice",
				DestinationSlug: "alerts",
				DestinationType: model.AlertDestinationTypeSlack,
				NonSecretConfig: []byte(tc.config),
			})
			require.EqualError(t, err, tc.message)
			require.Len(t, writes, 1)
			p := writes[0]
			require.Equal(t, slug.Slug("acme"), p.OrgSlug)
			require.Equal(t, slug.Slug("delivery"), p.AttemptSlug)
			require.Equal(t, tc.attempt, p.ProviderAttempt)
			require.Equal(t, model.AlertDeliveryAttemptStatusFailed, p.Status)
			require.Equal(t, "cancelled", p.JobState)
			require.Equal(t, &tc.category, p.ErrorCategory)
			require.Equal(t, &tc.message, p.ErrorMessage)
			require.Nil(t, p.RetryAfterAt)
			require.JSONEq(t, "{}", string(p.ProviderResponseMetadata))
		})
	}
}

func TestConnectionAttemptStorageErrors(t *testing.T) {
	failure := xerror.New(xerror.KindUnavailable, "TEST_STORAGE_FAILED", "storage failed")
	r := &fakeNotificationsRepo{
		findDeliveryWorkFn: func(context.Context, postgres.DBTX, repo.FindDeliveryWorkParams) (*repo.DeliveryWork, error) {
			return nil, failure
		},
	}
	svc := newTestService(r)
	params := DeliverNotificationParams{OrgSlug: "acme", RecordSlug: "notice", DestinationSlug: "alerts", AlertPolicySlug: "critical"}
	deliver := func() error { return svc.DeliverNotification(t.Context(), params) }
	require.ErrorIs(t, deliver(), failure)
	work := &repo.DeliveryWork{OrgSlug: "acme", RecordSlug: "notice", DestinationSlug: "alerts", DestinationType: model.AlertDestinationTypeSlack, SourceRefs: []byte("[]")}
	r.findDeliveryWorkFn = func(context.Context, postgres.DBTX, repo.FindDeliveryWorkParams) (*repo.DeliveryWork, error) {
		return work, nil
	}
	require.ErrorIs(t, deliver(), xerror.Unexpected())
	work.SourceRefs = nil
	r.claimConnectionDeliveryFn = func(context.Context, postgres.DBTX, repo.ClaimConnectionDeliveryParams) (repo.ConnectionDeliveryClaim, error) {
		return repo.ConnectionDeliveryClaim{}, failure
	}
	require.ErrorIs(t, deliver(), failure)
	r.claimConnectionDeliveryFn = func(context.Context, postgres.DBTX, repo.ClaimConnectionDeliveryParams) (repo.ConnectionDeliveryClaim, error) {
		return repo.ConnectionDeliveryClaim{Slug: "delivery", Acquired: true, ProviderAttempt: 1}, nil
	}
	r.finishConnectionDeliveryFn = func(context.Context, postgres.DBTX, repo.FinishConnectionDeliveryParams) error { return failure }
	require.ErrorIs(t, deliver(), failure)
}

func TestConnectionTestRechecksDestinationBeforeSending(t *testing.T) {
	failure := xerror.New(xerror.KindUnavailable, "TEST_LOOKUP_FAILED", "lookup failed")
	ctx := t.Context()
	var destination *repo.AlertDestination
	var lookupErr error
	svc := newTestService(&fakeNotificationsRepo{
		findAlertDestinationBySlugFn: func(_ context.Context, _ postgres.DBTX, org, dest slug.Slug) (*repo.AlertDestination, error) {
			require.Equal(t, slug.Slug("acme"), org)
			require.Equal(t, slug.Slug("alerts"), dest)
			return destination, lookupErr
		},
	}).(*service)
	var messages []string
	svc.connectionProviders[model.AlertDestinationTypeSlack] = connectionProviderFunc(func(_ context.Context, org, connection slug.Slug, text string) error {
		require.Equal(t, slug.Slug("acme"), org)
		require.Equal(t, slug.Slug("ops"), connection)
		messages = append(messages, text)
		return nil
	})
	params := DeliverNotificationParams{Test: true, OrgSlug: "acme"}
	deliver := func() error { return svc.DeliverNotification(ctx, params) }
	require.ErrorIs(t, deliver(), ErrInvalidInput)
	params.DestinationSlug = "alerts"
	lookupErr = ErrDestinationNotFound
	require.NoError(t, deliver())
	lookupErr = failure
	require.ErrorIs(t, deliver(), failure)
	lookupErr = nil
	destination = &repo.AlertDestination{Name: "Operations", Type: model.AlertDestinationTypeSlack, NonSecretConfig: []byte(`{"connection_slug":"ops"}`)}
	require.NoError(t, deliver())
	require.Empty(t, messages)
	destination.Enabled = true
	require.NoError(t, deliver())
	require.Equal(t, []string{"Braidplane alert destination test: Operations"}, messages)
}

func TestEmailAttemptRejectsMalformedRecipientLists(t *testing.T) {
	for _, raw := range []string{"", "[", `{"recipients":true}`, `{"recipients":[]}`, `{"recipients":[false]}`, `{"recipients":["ops@example.com","invalid"]}`} {
		recipients, err := parseNotificationEmailRecipients([]byte(raw))
		require.ErrorIs(t, err, ErrInvalidInput, raw)
		require.Nil(t, recipients, raw)
	}
}

func TestNotificationDispatchStopsOnPersistenceFailure(t *testing.T) {
	failure := xerror.New(xerror.KindUnavailable, "TEST_STORAGE_FAILED", "storage failed")
	producer := &fakeNotificationDeliveryProducer{}
	r := &fakeNotificationsRepo{
		upsertRecordFn: func(context.Context, postgres.DBTX, repo.UpsertRecordParams) (*repo.Record, error) {
			return nil, failure
		},
	}
	svc := newTestServiceWithDeliveryProducer(r, testutil.FakeClock{}, producer)
	upsert := func() {
		record, err := svc.UpsertRecord(t.Context(), UpsertRecordParams{
			OrgSlug:           "acme",
			Slug:              "notice",
			NotificationType:  model.NotificationTypePipelineRunFailed,
			Severity:          model.NotificationSeverityCritical,
			DedupeFingerprint: "failed-run",
			SourceEntityType:  model.EventEntityTypePipelineRun,
			SourceAction:      model.EventActionExecute,
		})
		require.ErrorIs(t, err, failure)
		require.Nil(t, record)
	}
	upsert()
	r.upsertRecordFn = func(context.Context, postgres.DBTX, repo.UpsertRecordParams) (*repo.Record, error) {
		return &repo.Record{Slug: "notice"}, nil
	}
	r.listDeliveryTargetsForRecordFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) ([]repo.DeliveryTarget, error) {
		return nil, failure
	}
	upsert()
	require.Empty(t, producer.calls)
	r.listDeliveryTargetsForRecordFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) ([]repo.DeliveryTarget, error) {
		return []repo.DeliveryTarget{{RecordSlug: "notice", DestinationSlug: "ops"}, {RecordSlug: "notice", DestinationSlug: "backup"}}, nil
	}
	r.updateRecordDispatchSummaryFn = func(_ context.Context, _ postgres.DBTX, p repo.UpdateRecordDispatchSummaryParams) (*repo.Record, error) {
		require.Equal(t, model.NotificationDispatchStatusQueued, p.Status)
		require.Equal(t, slug.Slug("ops"), p.DestinationSlug)
		require.Equal(t, "queued", p.JobState)
		return nil, failure
	}
	upsert()
	require.Len(t, producer.calls, 1)
}

func TestDeliveryAttemptFailureVisibleInRecentDiagnostics(t *testing.T) {
	var saved *repo.AlertDeliveryAttempt
	svc := newTestService(&fakeNotificationsRepo{
		markAlertDeliveryAttemptFailedFn: func(_ context.Context, _ postgres.DBTX, p repo.MarkAlertDeliveryAttemptFailedParams) (*repo.AlertDeliveryAttempt, error) {
			require.Equal(t, "failed", p.JobState)
			saved = &repo.AlertDeliveryAttempt{
				OrgSlug: p.OrgSlug, Slug: p.AttemptSlug, NotificationRecordSlug: "notice",
				Status: model.AlertDeliveryAttemptStatusFailed, ProviderAttempt: p.ProviderAttempt,
				ErrorCategory: p.ErrorCategory, ErrorMessage: p.ErrorMessage, FailedAt: &p.FailedAt,
				ProviderResponseMetadata: p.ProviderResponseMetadata,
			}
			return saved, nil
		},
		listRecentAlertDeliveryAttemptsForRecordsFn: func(_ context.Context, _ postgres.DBTX, org slug.Slug, records []slug.Slug, limit int) ([]*repo.AlertDeliveryAttempt, error) {
			require.NotNil(t, saved)
			require.Equal(t, org, saved.OrgSlug)
			require.Equal(t, []slug.Slug{saved.NotificationRecordSlug}, records)
			require.Equal(t, 1, limit)
			return []*repo.AlertDeliveryAttempt{saved}, nil
		},
	})
	err := svc.MarkAlertDeliveryAttemptFailed(t.Context(), MarkAlertDeliveryAttemptFailedParams{
		OrgSlug: "acme", AttemptSlug: "delivery", ProviderAttempt: 3,
		ErrorCategory: " timeout ", ErrorMessage: " Delivery timed out ",
		ProviderResponseMetadata: map[string]any{"region": "west"},
	})
	require.NoError(t, err)
	items, err := svc.ListRecentAlertDeliveryAttemptsForRecords(t.Context(), "acme", []slug.Slug{"notice"}, 1)
	require.NoError(t, err)
	require.Len(t, items, 1)
	item := items[0]
	require.Equal(t, slug.Slug("delivery"), item.Slug)
	require.Equal(t, model.AlertDeliveryAttemptStatusFailed, item.Status)
	require.Equal(t, 3, item.ProviderAttempt)
	require.Equal(t, testStringPtr("timeout"), item.ErrorCategory)
	require.Equal(t, testStringPtr("Delivery timed out"), item.ErrorMessage)
	require.Equal(t, map[string]any{"region": "west"}, item.ProviderResponseMetadata)
	require.NotNil(t, item.FailedAt)
}
