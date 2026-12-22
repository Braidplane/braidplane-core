package notifications

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
)

// A successful scan leaves a zero-valued row, including empty stored enums.
type notificationResult struct{ err error }

func (r notificationResult) QueryRow(context.Context, string, ...any) pgx.Row { return r }
func (r notificationResult) Scan(...any) error                                { return r.err }
func (r notificationResult) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, r.err
}

func (r notificationResult) Query(context.Context, string, ...any) (pgx.Rows, error) {
	if r.err != nil {
		return nil, r.err
	}
	return &emptyNotificationRow{}, nil
}

type emptyNotificationRow struct {
	pgx.Rows
	read bool
}

func (r *emptyNotificationRow) Next() bool {
	if r.read {
		return false
	}
	r.read = true
	return true
}
func (*emptyNotificationRow) Close()            {}
func (*emptyNotificationRow) Err() error        { return nil }
func (*emptyNotificationRow) Scan(...any) error { return nil }

func TestNotificationPersistenceFailures(t *testing.T) {
	ctx := t.Context()
	repo := New()
	queued := CreateAlertDeliveryAttemptParams{ProviderAttempt: 1, Status: model.AlertDeliveryAttemptStatusQueued}
	for _, tc := range []struct {
		name       string
		call       func(postgres.DBTX) (any, error)
		missing    error
		foreignKey error
		constraint string
		conflict   error
		corrupt    string
	}{
		{
			name: "CreateAlertDestination",
			call: func(db postgres.DBTX) (any, error) {
				return repo.CreateAlertDestination(ctx, db, CreateAlertDestinationParams{})
			},
			missing:    ErrDestinationInvalidInput,
			foreignKey: ErrDestinationInvalidInput,
			constraint: "uq_alert_destinations_org_slug",
			conflict:   ErrDestinationSlugTaken,
			corrupt:    "alert destination type",
		},
		{
			name: "FindAlertDestinationBySlug",
			call: func(db postgres.DBTX) (any, error) {
				return repo.FindAlertDestinationBySlug(ctx, db, "org", "ops")
			},
			missing: ErrDestinationNotFound,
			corrupt: "alert destination type",
		},
		{
			name: "UpdateAlertDestination",
			call: func(db postgres.DBTX) (any, error) {
				return repo.UpdateAlertDestination(ctx, db, UpdateAlertDestinationParams{})
			},
			missing:    ErrDestinationNotFound,
			foreignKey: ErrDestinationInvalidInput,
			corrupt:    "alert destination type",
		},
		{
			name: "ListAlertDestinationsByOrganization",
			call: func(db postgres.DBTX) (any, error) {
				return repo.ListAlertDestinationsByOrganization(ctx, db, "org", model.ListRequest{})
			},
			corrupt: "alert destination type",
		},
		{
			name: "CreateAlertPolicy",
			call: func(db postgres.DBTX) (any, error) {
				return repo.CreateAlertPolicy(ctx, db, CreateAlertPolicyParams{})
			},
			missing:    ErrAlertPolicyInvalidInput,
			foreignKey: ErrAlertPolicyInvalidInput,
			constraint: "uq_alert_policies_org_slug",
			conflict:   ErrAlertPolicySlugTaken,
			corrupt:    "alert policy scope",
		},
		{
			name: "FindAlertPolicyBySlug",
			call: func(db postgres.DBTX) (any, error) {
				return repo.FindAlertPolicyBySlug(ctx, db, "org", "policy")
			},
			missing: ErrAlertPolicyNotFound,
			corrupt: "alert policy scope",
		},
		{
			name: "UpdateAlertPolicy",
			call: func(db postgres.DBTX) (any, error) {
				return repo.UpdateAlertPolicy(ctx, db, UpdateAlertPolicyParams{})
			},
			missing:    ErrAlertPolicyInvalidInput,
			foreignKey: ErrAlertPolicyInvalidInput,
			corrupt:    "alert policy scope",
		},
		{
			name: "ListAlertPoliciesByOrganization",
			call: func(db postgres.DBTX) (any, error) {
				return repo.ListAlertPoliciesByOrganization(ctx, db, "org", model.ListRequest{})
			},
			corrupt: "alert policy scope",
		},
		{
			name: "UpsertRecord",
			call: func(db postgres.DBTX) (any, error) {
				return repo.UpsertRecord(ctx, db, UpsertRecordParams{})
			},
			missing:    ErrRecordInvalidInput,
			foreignKey: ErrRecordInvalidInput,
			constraint: "uq_notification_records_org_slug",
			conflict:   ErrRecordSlugTaken,
			corrupt:    "notification type",
		},
		{
			name: "FindRecordBySlug",
			call: func(db postgres.DBTX) (any, error) {
				return repo.FindRecordBySlug(ctx, db, "org", "record")
			},
			missing: ErrRecordNotFound,
			corrupt: "notification type",
		},
		{
			name: "ListRecordsByOrganization",
			call: func(db postgres.DBTX) (any, error) {
				return repo.ListRecordsByOrganization(ctx, db, "org", ListRecordFilters{}, model.ListRequest{})
			},
			corrupt: "notification type",
		},
		{
			name: "AcknowledgeRecord",
			call: func(db postgres.DBTX) (any, error) {
				return repo.AcknowledgeRecord(ctx, db, AcknowledgeRecordParams{})
			},
			missing: ErrRecordNotFound,
			corrupt: "notification type",
		},
		{
			name: "ResolveRecord",
			call: func(db postgres.DBTX) (any, error) {
				return repo.ResolveRecord(ctx, db, ResolveRecordParams{})
			},
			missing: ErrRecordNotFound,
			corrupt: "notification type",
		},
		{
			name: "UpdateRecordDispatchSummary",
			call: func(db postgres.DBTX) (any, error) {
				return repo.UpdateRecordDispatchSummary(ctx, db, UpdateRecordDispatchSummaryParams{Status: model.NotificationDispatchStatusQueued})
			},
			missing: ErrRecordNotFound,
			corrupt: "notification type",
		},
		{
			name: "FindDeliveryWork",
			call: func(db postgres.DBTX) (any, error) {
				return repo.FindDeliveryWork(ctx, db, FindDeliveryWorkParams{})
			},
			missing: ErrDeliveryNotFound,
			corrupt: "alert destination type",
		},
		{
			name: "ListDeliveryTargetsForRecord",
			call: func(db postgres.DBTX) (any, error) {
				return repo.ListDeliveryTargetsForRecord(ctx, db, "org", "record")
			},
			corrupt: "alert destination type",
		},
		{
			name: "CreateAlertDeliveryAttempt",
			call: func(db postgres.DBTX) (any, error) {
				return repo.CreateAlertDeliveryAttempt(ctx, db, queued)
			},
			missing:    ErrDeliveryInvalidInput,
			foreignKey: ErrDeliveryInvalidInput,
			constraint: "uq_alert_delivery_attempts_slug",
			conflict:   ErrDeliveryInvalidInput,
			corrupt:    "alert destination type",
		},
		{
			name: "MarkAlertDeliveryAttemptSent",
			call: func(db postgres.DBTX) (any, error) {
				return repo.MarkAlertDeliveryAttemptSent(ctx, db, MarkAlertDeliveryAttemptSentParams{ProviderAttempt: 1})
			},
			missing: ErrDeliveryNotFound,
			corrupt: "alert destination type",
		},
		{
			name: "MarkAlertDeliveryAttemptFailed",
			call: func(db postgres.DBTX) (any, error) {
				return repo.MarkAlertDeliveryAttemptFailed(ctx, db, MarkAlertDeliveryAttemptFailedParams{ProviderAttempt: 1})
			},
			missing: ErrDeliveryNotFound,
			corrupt: "alert destination type",
		},
		{
			name: "ListAlertDeliveryAttemptsForRecord",
			call: func(db postgres.DBTX) (any, error) {
				return repo.ListAlertDeliveryAttemptsForRecord(ctx, db, "org", "record", model.ListRequest{})
			},
			corrupt: "alert destination type",
		},
		{
			name: "ListRecentAlertDeliveryAttemptsForRecords",
			call: func(db postgres.DBTX) (any, error) {
				return repo.ListRecentAlertDeliveryAttemptsForRecords(ctx, db, "org", []slug.Slug{"record"}, 1)
			},
			corrupt: "alert destination type",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			check := func(cause, want error) {
				t.Helper()
				got, err := tc.call(notificationResult{err: cause})
				require.Nil(t, got)
				require.ErrorIs(t, err, want)
				require.ErrorIs(t, err, cause)
			}
			check(context.Canceled, context.Canceled)
			if tc.missing != nil {
				check(pgx.ErrNoRows, tc.missing)
			}
			if tc.foreignKey != nil {
				check(&pgconn.PgError{Code: "23503"}, tc.foreignKey)
			}
			if tc.constraint != "" {
				check(&pgconn.PgError{Code: "23505", ConstraintName: tc.constraint}, tc.conflict)
			}
			got, err := tc.call(notificationResult{})
			require.Nil(t, got)
			require.ErrorIs(t, err, xerror.Unexpected())
			require.ErrorContains(t, err, "invalid persisted "+tc.corrupt)
		})
	}
}

func TestNotificationBindingAndDeletionFailures(t *testing.T) {
	ctx := t.Context()
	repo := New()
	missing := notificationResult{err: pgx.ErrNoRows}
	require.ErrorIs(t, repo.DeleteAlertPolicy(ctx, missing, "org", "policy"), ErrAlertPolicyNotFound)
	require.ErrorIs(t, repo.DeleteAlertDestination(ctx, missing, "org", "ops"), ErrDestinationNotFound)
	require.ErrorIs(t, repo.BindAlertPolicyDestination(ctx, notificationResult{}, BindAlertPolicyDestinationParams{}), ErrAlertPolicyNotFound)
	failed := notificationResult{err: context.Canceled}
	require.ErrorIs(t, repo.DeleteAlertPolicy(ctx, failed, "org", "policy"), context.Canceled)
	require.ErrorIs(t, repo.DeleteAlertDestination(ctx, failed, "org", "ops"), context.Canceled)
	require.ErrorIs(t, repo.ClearAlertPolicyDestinations(ctx, failed, "org", "policy"), context.Canceled)
	require.ErrorIs(t, repo.BindAlertPolicyDestination(ctx, failed, BindAlertPolicyDestinationParams{}), context.Canceled)
}

func TestNotificationListBoundsBeforeQuery(t *testing.T) {
	ctx := t.Context()
	repo := New()
	req := model.ListRequest{Cursor: "bad"}
	want := xerror.InvalidInput(xerror.Cursor)
	_, err := repo.ListAlertDestinationsByOrganization(ctx, nil, "org", req)
	require.ErrorIs(t, err, want)
	_, err = repo.ListAlertPoliciesByOrganization(ctx, nil, "org", req)
	require.ErrorIs(t, err, want)
	_, err = repo.ListRecordsByOrganization(ctx, nil, "org", ListRecordFilters{}, req)
	require.ErrorIs(t, err, want)
	_, err = repo.ListAlertDeliveryAttemptsForRecord(ctx, nil, "org", "record", req)
	require.ErrorIs(t, err, want)
	records := []slug.Slug{"record"}
	recent, err := repo.ListRecentAlertDeliveryAttemptsForRecords(ctx, nil, "org", records, 0)
	require.NoError(t, err)
	require.Equal(t, []*AlertDeliveryAttempt{}, recent)
	_, err = repo.ListRecentAlertDeliveryAttemptsForRecords(ctx, nil, "org", records, math.MaxInt32+1)
	require.ErrorIs(t, err, ErrDeliveryInvalidInput)
}

func TestDeliveryAttemptWriteGuards(t *testing.T) {
	ctx := t.Context()
	repo := New()
	_, err := repo.CreateAlertDeliveryAttempt(ctx, nil, CreateAlertDeliveryAttemptParams{Status: model.AlertDeliveryAttemptStatusSent, ProviderAttempt: 1})
	require.ErrorIs(t, err, ErrDeliveryInvalidInput)
	for _, n := range []int{0, -1, math.MaxInt32 + 1} {
		_, err = repo.CreateAlertDeliveryAttempt(ctx, nil, CreateAlertDeliveryAttemptParams{Status: model.AlertDeliveryAttemptStatusQueued, ProviderAttempt: n})
		require.ErrorIs(t, err, ErrDeliveryInvalidInput)
		_, err = repo.MarkAlertDeliveryAttemptSent(ctx, nil, MarkAlertDeliveryAttemptSentParams{ProviderAttempt: n})
		require.ErrorIs(t, err, ErrDeliveryInvalidInput)
		_, err = repo.MarkAlertDeliveryAttemptFailed(ctx, nil, MarkAlertDeliveryAttemptFailedParams{ProviderAttempt: n})
		require.ErrorIs(t, err, ErrDeliveryInvalidInput)
		require.ErrorIs(t, repo.FinishConnectionDelivery(ctx, nil, FinishConnectionDeliveryParams{ProviderAttempt: n}), ErrDeliveryInvalidInput)
	}
}

func TestDeliveryClaimAndLeaseFailures(t *testing.T) {
	ctx := t.Context()
	repo := New()
	for name, claim := range map[string]func(context.Context, postgres.DBTX, ClaimConnectionDeliveryParams) (ConnectionDeliveryClaim, error){
		"connection": repo.ClaimConnectionDelivery, "validation email": ClaimValidationEmailDelivery,
	} {
		t.Run(name, func(t *testing.T) {
			for _, tc := range []struct{ cause, want error }{{pgx.ErrNoRows, ErrDeliveryNotFound}, {context.Canceled, context.Canceled}, {nil, ErrDeliveryInvalidInput}} {
				got, err := claim(ctx, notificationResult{err: tc.cause}, ClaimConnectionDeliveryParams{})
				require.ErrorIs(t, err, tc.want)
				require.Equal(t, ConnectionDeliveryClaim{}, got)
			}
		})
	}
	finish := FinishConnectionDeliveryParams{ProviderAttempt: 1}
	require.ErrorIs(t, repo.FinishConnectionDelivery(ctx, notificationResult{}, finish), ErrDeliveryNotFound)
	failed := notificationResult{err: context.Canceled}
	require.ErrorIs(t, repo.FinishConnectionDelivery(ctx, failed, finish), context.Canceled)
	lease, err := ReconcileRefusedValidationEmail(ctx, failed, 1, time.Time{})
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, lease)
}
