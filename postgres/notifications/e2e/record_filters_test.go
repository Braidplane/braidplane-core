package e2e

import (
	"encoding/json"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/containerfixture"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/notifications"
)

func TestMain(m *testing.M) {
	os.Exit(containerfixture.Run(m, "database"))
}

func TestRecordFiltersRespectTenantAndRollback(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	ctx := t.Context()
	pool := e2edb.OpenPostgresPool(t, "notification record filters")
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = tx.Exec(ctx, `INSERT INTO organizations (slug,name) VALUES ('east','East'),('west','West')`)
	require.NoError(t, err)
	repo := notifications.New()
	p := notifications.UpsertRecordParams{
		OrgSlug: "east", Slug: "ledger-error", NotificationType: model.NotificationTypePipelineRunFailed,
		Severity: model.NotificationSeverityCritical, LifecycleState: model.NotificationLifecycleStateOpen,
		DedupeFingerprint: "ledger-error", SourceEntityType: model.EventEntityTypePipelineRun, SourceAction: model.EventActionExecute,
		SafeMetadata: json.RawMessage(`{}`), SourceRefs: json.RawMessage(`{"source_ref":"ledger"}`), ObservedAt: time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC),
	}
	east, err := repo.UpsertRecord(ctx, tx, p)
	require.NoError(t, err)
	p.OrgSlug = "west"
	west, err := repo.UpsertRecord(ctx, tx, p)
	require.NoError(t, err)
	require.Equal(t, p.OrgSlug, west.OrgSlug)
	p.OrgSlug = "east"
	p.Slug = "ledger-warning"
	p.DedupeFingerprint = "ledger-warning"
	p.Severity = model.NotificationSeverityWarning
	_, err = repo.UpsertRecord(ctx, tx, p)
	require.NoError(t, err)

	filters := notifications.ListRecordFilters{
		NotificationType: &p.NotificationType,
		Severity:         &east.Severity,
		SourceKind:       &p.SourceEntityType,
		SourceAction:     &p.SourceAction,
		SourceRef:        new(slug.Slug("ledger")),
	}
	req := model.ListRequest{Limit: 10, Order: "desc"}
	rows, err := repo.ListRecordsByOrganization(ctx, tx, "east", filters, req)
	require.NoError(t, err)
	require.Equal(t, []*notifications.Record{east}, rows)
	_, err = repo.ResolveRecord(ctx, tx, notifications.ResolveRecordParams{OrgSlug: "east", RecordSlug: east.Slug, ResolvedAt: p.ObservedAt.Add(time.Minute)})
	require.NoError(t, err)
	rows, err = repo.ListRecordsByOrganization(ctx, tx, "east", filters, req)
	require.NoError(t, err)
	require.Empty(t, rows)
	resolved := model.NotificationLifecycleStateResolved
	filters.LifecycleState = &resolved
	rows, err = repo.ListRecordsByOrganization(ctx, tx, "east", filters, req)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Equal(t, resolved, rows[0].LifecycleState)
	require.Equal(t, east.Slug, rows[0].Slug)
	other, err := repo.FindRecordBySlug(ctx, tx, "west", west.Slug)
	require.NoError(t, err)
	require.Equal(t, west, other)
	verifyFailedDelivery(t, tx, east)
	require.NoError(t, tx.Rollback(ctx))
	_, err = repo.FindRecordBySlug(ctx, pool, "east", east.Slug)
	require.ErrorIs(t, err, notifications.ErrRecordNotFound)
}

func verifyFailedDelivery(t *testing.T, tx postgres.DBTX, record *notifications.Record) {
	t.Helper()
	ctx := t.Context()
	repo := notifications.New()
	org := record.OrgSlug
	policy, err := repo.CreateAlertPolicy(ctx, tx, notifications.CreateAlertPolicyParams{
		OrgSlug: org, Slug: "on-call", Name: "On call", Scope: model.AlertPolicyScopeOrganization, Enabled: true,
	})
	require.NoError(t, err)
	binding := notifications.BindAlertPolicyDestinationParams{OrgSlug: org, AlertPolicySlug: policy.Slug, DestinationSlug: "ops"}
	require.ErrorIs(t, repo.BindAlertPolicyDestination(ctx, tx, binding), notifications.ErrDestinationNotFound)
	destination, err := repo.CreateAlertDestination(ctx, tx, notifications.CreateAlertDestinationParams{
		OrgSlug: org, Slug: binding.DestinationSlug, Name: "Ops", Type: model.AlertDestinationTypeEmail, Enabled: true, NonSecretConfig: json.RawMessage(`{}`),
	})
	require.NoError(t, err)
	require.NoError(t, repo.BindAlertPolicyDestination(ctx, tx, binding))
	now := time.Date(2026, 1, 1, 12, 2, 0, 0, time.UTC)
	queued, err := repo.CreateAlertDeliveryAttempt(ctx, tx, notifications.CreateAlertDeliveryAttemptParams{
		OrgSlug: org, Slug: "ops-attempt", NotificationRecordSlug: record.Slug, AlertPolicySlug: policy.Slug,
		DestinationSlug: destination.Slug, DestinationType: destination.Type, Status: model.AlertDeliveryAttemptStatusQueued,
		ProviderAttempt: 1, JobKind: "notification_delivery", JobQueue: "notification_delivery", JobState: "queued", QueuedAt: now,
	})
	require.NoError(t, err)
	require.Equal(t, model.AlertDeliveryAttemptStatusQueued, queued.Status)
	failure := notifications.MarkAlertDeliveryAttemptFailedParams{
		OrgSlug: "west", AttemptSlug: queued.Slug, ProviderAttempt: 2, JobState: "failed", FailedAt: now.Add(time.Minute),
	}
	_, err = repo.MarkAlertDeliveryAttemptFailed(ctx, tx, failure)
	require.ErrorIs(t, err, notifications.ErrDeliveryNotFound)
	failure.OrgSlug = org
	failed, err := repo.MarkAlertDeliveryAttemptFailed(ctx, tx, failure)
	require.NoError(t, err)
	require.Equal(t, model.AlertDeliveryAttemptStatusFailed, failed.Status)
	require.Equal(t, 2, failed.ProviderAttempt)
	require.Nil(t, failed.SentAt)
	require.Nil(t, failed.ErrorMessage)
	require.NotNil(t, failed.FailedAt)
	require.Equal(t, failure.FailedAt, failed.FailedAt.UTC())
	_, err = repo.MarkAlertDeliveryAttemptSent(ctx, tx, notifications.MarkAlertDeliveryAttemptSentParams{
		OrgSlug: org, AttemptSlug: queued.Slug, ProviderAttempt: 2, SentAt: now.Add(2 * time.Minute), JobState: "sent",
	})
	require.ErrorIs(t, err, notifications.ErrDeliveryNotFound)
	attempts, err := repo.ListAlertDeliveryAttemptsForRecord(ctx, tx, org, record.Slug, model.ListRequest{Limit: 10, Order: "desc"})
	require.NoError(t, err)
	require.Equal(t, []*notifications.AlertDeliveryAttempt{failed}, attempts)
}
