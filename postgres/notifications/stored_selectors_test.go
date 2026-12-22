package notifications

import (
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
)

func TestStoredPolicySelectorsAcrossReadsAndWrites(t *testing.T) {
	text := func(s string) pgtype.Text { return pgtype.Text{String: s, Valid: true} }
	valid := dbgen.CreateAlertPolicyRow{
		Scope:            "organization",
		SourceKind:       text("pipeline_run"),
		SourceRef:        text("ledger"),
		SourceAction:     text("execute"),
		NotificationType: text("pipeline.run_failed"),
		Severity:         text("critical"),
		LifecycleState:   text("open"),
	}
	for _, tc := range []struct {
		field  string
		change func(*dbgen.CreateAlertPolicyRow)
	}{
		{"", func(*dbgen.CreateAlertPolicyRow) {}},
		{"notification_type", func(r *dbgen.CreateAlertPolicyRow) { r.NotificationType = text("unknown") }},
		{"severity", func(r *dbgen.CreateAlertPolicyRow) { r.Severity = text("unknown") }},
		{"lifecycle_state", func(r *dbgen.CreateAlertPolicyRow) { r.LifecycleState = text("unknown") }},
		{"source_action", func(r *dbgen.CreateAlertPolicyRow) { r.SourceAction = text("unknown") }},
		{"source_kind", func(r *dbgen.CreateAlertPolicyRow) { r.SourceKind = text("unknown") }},
		{"source_ref", func(r *dbgen.CreateAlertPolicyRow) { r.SourceRef = text("bad ref") }},
	} {
		row := valid
		tc.change(&row)
		read := dbgen.ListAlertPoliciesByOrganizationRow{
			Scope:            row.Scope,
			SourceKind:       row.SourceKind,
			SourceRef:        row.SourceRef,
			SourceAction:     row.SourceAction,
			NotificationType: row.NotificationType,
			Severity:         row.Severity,
			LifecycleState:   row.LifecycleState,
		}
		check := func(p *AlertPolicy, err error) {
			t.Helper()
			if tc.field != "" {
				require.Nil(t, p)
				require.ErrorIs(t, err, xerror.Unexpected())
				require.ErrorContains(t, err, "invalid persisted alert policy "+tc.field)
				return
			}
			require.NoError(t, err)
			require.Equal(t, new(model.EventEntityTypePipelineRun), p.SourceKind)
			require.NotNil(t, p.SourceRef)
			require.Equal(t, "ledger", p.SourceRef.String())
			require.Equal(t, new(model.EventActionExecute), p.SourceAction)
			require.Equal(t, new(model.NotificationTypePipelineRunFailed), p.NotificationType)
			require.Equal(t, new(model.NotificationSeverityCritical), p.Severity)
			require.Equal(t, new(model.NotificationLifecycleStateOpen), p.LifecycleState)
		}
		check(alertPolicyFromCreateRow(row, "org"))
		check(alertPolicyFromListRow(read, "org"))
		check(alertPolicyFromFindRow(dbgen.FindAlertPolicyBySlugRow(read), "org"))
		check(alertPolicyFromUpdateRow(dbgen.UpdateAlertPolicyRow(read), "org"))
	}
}

func TestDeliveryRejectsInvalidStoredContext(t *testing.T) {
	for _, tc := range []struct {
		field   string
		corrupt func(*dbgen.ListNotificationDeliveryTargetsForRecordRow)
	}{
		{"notification type", func(r *dbgen.ListNotificationDeliveryTargetsForRecordRow) { r.NotificationType = "unknown" }},
		{"notification severity", func(r *dbgen.ListNotificationDeliveryTargetsForRecordRow) { r.Severity = "unknown" }},
		{"event entity type", func(r *dbgen.ListNotificationDeliveryTargetsForRecordRow) { r.SourceEntityType = "unknown" }},
		{"event action", func(r *dbgen.ListNotificationDeliveryTargetsForRecordRow) { r.SourceAction = "unknown" }},
	} {
		row := dbgen.ListNotificationDeliveryTargetsForRecordRow{
			DestinationType:  "email",
			NotificationType: "pipeline.run_failed",
			Severity:         "critical",
			SourceEntityType: "pipeline_run",
			SourceAction:     "execute",
		}
		tc.corrupt(&row)
		target, err := deliveryTargetFromRow(row)
		require.Zero(t, target)
		require.ErrorIs(t, err, xerror.Unexpected())
		require.ErrorContains(t, err, "invalid persisted "+tc.field)
		work, err := deliveryWorkFromRow(dbgen.FindNotificationDeliveryWorkRow{
			DestinationType:  row.DestinationType,
			NotificationType: row.NotificationType,
			Severity:         row.Severity,
			SourceEntityType: row.SourceEntityType,
			SourceAction:     row.SourceAction,
		})
		require.Nil(t, work)
		require.ErrorIs(t, err, xerror.Unexpected())
		require.ErrorContains(t, err, "invalid persisted "+tc.field)
	}
	attempt, err := alertDeliveryAttemptFromFailedRow(dbgen.MarkAlertDeliveryAttemptFailedRow{DestinationType: "email", Status: "unknown"})
	require.Nil(t, attempt)
	require.ErrorIs(t, err, xerror.Unexpected())
	require.ErrorContains(t, err, "invalid persisted alert delivery attempt status")
}

func TestStoredRecordRejectsUnknownStateAndSource(t *testing.T) {
	for _, tc := range []struct {
		field   string
		corrupt func(*dbgen.UpsertNotificationRecordRow)
	}{
		{"notification severity", func(r *dbgen.UpsertNotificationRecordRow) { r.Severity = "unknown" }},
		{"notification lifecycle state", func(r *dbgen.UpsertNotificationRecordRow) { r.LifecycleState = "unknown" }},
		{"event entity type", func(r *dbgen.UpsertNotificationRecordRow) { r.SourceEntityType = "unknown" }},
		{"event action", func(r *dbgen.UpsertNotificationRecordRow) { r.SourceAction = "unknown" }},
	} {
		row := dbgen.UpsertNotificationRecordRow{
			NotificationType: "pipeline.run_failed",
			Severity:         "critical",
			LifecycleState:   "open",
			SourceEntityType: "pipeline_run",
			SourceAction:     "execute",
		}
		tc.corrupt(&row)
		record, err := recordFromUpsertRow(row, "org")
		require.Nil(t, record)
		require.ErrorIs(t, err, xerror.Unexpected())
		require.ErrorContains(t, err, "invalid persisted "+tc.field)
	}
}
