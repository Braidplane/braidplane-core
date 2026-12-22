package pipelinetriggers

import (
	"math"
	"testing"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
)

func TestTriggerWritesRejectOutOfRangeRetryFields(t *testing.T) {
	t.Parallel()
	ctx, r := t.Context(), NewRepository()
	invalid := xerror.InvalidInput(xerror.PipelineTrigger)
	high := math.MaxInt32 + 1
	for field, policy := range map[string]model.PipelineTriggerRetryPolicy{
		"max_attempts":          {MaxAttempts: high},
		"initial_delay_seconds": {InitialDelaySeconds: math.MinInt32 - 1},
		"max_delay_seconds":     {MaxDelaySeconds: high},
		"max_elapsed_seconds":   {MaxElapsedSeconds: &high},
	} {
		t.Run(field, func(t *testing.T) {
			_, err := r.CreatePipelineTrigger(ctx, nil, "org", "sales", "prod", CreatePipelineTriggerParams{RetryPolicy: policy})
			require.ErrorIs(t, err, invalid)
			require.ErrorContains(t, err, field)
			_, err = r.UpdatePipelineTrigger(ctx, nil, "org", "sales", "prod", "daily", UpdatePipelineTriggerParams{RetryPolicy: policy})
			require.ErrorIs(t, err, invalid)
			require.ErrorContains(t, err, field)
			_, err = r.RecordTriggerRetryAttempt(ctx, nil, TriggerRetryAttemptRecord{RootRunSlug: "root", AttemptNumber: 2, RetryPolicy: policy})
			require.ErrorIs(t, err, invalid)
			require.ErrorContains(t, err, field)
		})
	}
	for _, record := range []TriggerRetryAttemptRecord{{RootRunSlug: "root"}, {RootRunSlug: "root", AttemptNumber: high}, {AttemptNumber: 2}} {
		_, err := r.RecordTriggerRetryAttempt(ctx, nil, record)
		require.ErrorIs(t, err, invalid)
	}
	require.ErrorIs(t, r.CompleteTriggerRetryAttempt(ctx, nil, "org", "sales", "prod", "attempt", model.PipelineTriggerRetryAttemptStatusQueued, nil, nil), invalid)
}

func TestTriggerListsRejectMalformedTimeCursor(t *testing.T) {
	t.Parallel()
	r := NewRepository()
	page := model.ListRequest{Cursor: "bad-time_daily"}
	_, err := r.ListPipelineTriggers(t.Context(), nil, "org", "sales", "prod", model.PipelineTriggerListRequest{ListRequest: page})
	require.ErrorContains(t, err, "build pipeline trigger cursor values")
	_, err = r.ListScheduleFiresForTrigger(t.Context(), nil, "org", "sales", "prod", "daily", page)
	require.ErrorContains(t, err, "build pipeline schedule fire cursor values")
}

func TestTriggerProjectionRejectsCorruptConfiguration(t *testing.T) {
	t.Parallel()
	for name, change := range map[string]func(*triggerFields){
		"type":              func(f *triggerFields) { f.TriggerType = "invalid" },
		"version":           func(f *triggerFields) { f.VersionPolicy = "invalid" },
		"backoff":           func(f *triggerFields) { f.RetryBackoffStrategy = "invalid" },
		"failure kinds":     func(f *triggerFields) { f.RetryableFailureKinds = []string{"invalid"} },
		"misfire":           func(f *triggerFields) { f.ScheduleMisfirePolicy.String = "invalid" },
		"webhook mappings":  func(f *triggerFields) { f.TriggerType = "webhook"; f.WebhookInputMappings = []byte("{}") },
		"completion config": func(f *triggerFields) { f.TriggerType = "completion"; f.CompletionConfig = []byte("[]") },
	} {
		t.Run(name, func(t *testing.T) {
			f := triggerFields{TriggerType: "schedule", VersionPolicy: "latest_deployed", RetryBackoffStrategy: "none", CreatedByActorType: "system", UpdatedByActorType: "system", ScheduleMisfirePolicy: pgtype.Text{String: "skip", Valid: true}}
			_, err := triggerFromFields(f)
			require.NoError(t, err)
			change(&f)
			got, err := triggerFromFields(f)
			require.ErrorIs(t, err, xerror.Unexpected())
			require.Nil(t, got)
		})
	}
}

func TestRetryWorkerRejectsCorruptExecutionSnapshot(t *testing.T) {
	t.Parallel()
	for name, change := range map[string]func(*dbgen.LoadTriggerRetryAttemptForExecutionRow){
		"backoff": func(row *dbgen.LoadTriggerRetryAttemptForExecutionRow) { row.RetryBackoffStrategy = "invalid" },
		"retryable kinds": func(row *dbgen.LoadTriggerRetryAttemptForExecutionRow) {
			row.RetryableFailureKinds = []string{"invalid"}
		},
		"failure": func(row *dbgen.LoadTriggerRetryAttemptForExecutionRow) {
			row.FailureKind = pgtype.Text{String: "invalid", Valid: true}
		},
		"source":     func(row *dbgen.LoadTriggerRetryAttemptForExecutionRow) { row.SourceType = "invalid" },
		"entrypoint": func(row *dbgen.LoadTriggerRetryAttemptForExecutionRow) { row.SourceEntrypoint = "invalid" },
		"actor":      func(row *dbgen.LoadTriggerRetryAttemptForExecutionRow) { row.SourceActorType = "invalid" },
	} {
		t.Run(name, func(t *testing.T) {
			row := dbgen.LoadTriggerRetryAttemptForExecutionRow{Status: "queued", VersionPolicy: "latest_deployed", RetryBackoffStrategy: "fixed", SourceType: "schedule", SourceEntrypoint: "scheduler", SourceActorType: "system"}
			_, err := retryAttemptFromExecutionRow(row)
			require.NoError(t, err)
			change(&row)
			got, err := retryAttemptFromExecutionRow(row)
			require.ErrorIs(t, err, xerror.Unexpected())
			require.Zero(t, got)
		})
	}
}

func TestTriggerDiagnosticsRejectInvalidStoredValues(t *testing.T) {
	t.Parallel()
	for _, row := range []dbgen.ListScheduleFiresForTriggerRow{
		{Status: "invalid", MisfireResult: "on_time"},
		{Status: "failed", MisfireResult: "invalid"},
		{Status: "failed", MisfireResult: "on_time", PreflightAt: pgtype.Timestamptz{Valid: true}, PreflightDiagnostics: []byte("{}")},
	} {
		got, err := scheduleFireDiagnosticFromRow(row)
		require.ErrorIs(t, err, xerror.Unexpected())
		require.Zero(t, got)
	}
	for _, row := range []dbgen.ListTriggerRetryAttemptsForRunRow{
		{Status: "invalid"},
		{Status: "failed", FailureKind: pgtype.Text{String: "invalid", Valid: true}},
	} {
		got, err := retryAttemptDiagnosticFromRow(row)
		require.ErrorIs(t, err, xerror.Unexpected())
		require.Zero(t, got)
	}
}
