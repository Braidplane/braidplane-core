package e2e

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/textproto"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/email"
	"github.com/Braidplane/braidplane-core/service/notificationsvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

type validationSMTPFixture struct {
	email.Service
	dispatch func(context.Context, model.NotificationEmailRecipient, model.NotificationEmail) error
}

func (f validationSMTPFixture) Notification(ctx context.Context, recipient model.NotificationEmailRecipient, message model.NotificationEmail) error {
	return f.dispatch(ctx, recipient, message)
}

type unlimitedSMTPFixture struct{}

func (unlimitedSMTPFixture) Attempt(context.Context, httpsecurity.AbuseLimit) (httpsecurity.AbuseDecision, error) {
	return httpsecurity.AbuseDecision{Allowed: true}, nil
}

func checkDelegatedValidationEmail(t *testing.T, db *pgxpool.Pool, grantID int64, scopes []string, service notificationsvc.Service,
	validate func(*testing.T, int) string,
) {
	t.Helper()
	ctx := t.Context()
	exec := func(statement string, args ...any) {
		t.Helper()
		_, err := db.Exec(ctx, statement, args...)
		require.NoError(t, err)
	}
	exec(`UPDATE alert_destinations SET non_secret_config='{"recipients":["first@example.test","second@example.test"]}'
WHERE organization_id=10 AND slug='fixture-validation-alert'`)
	exec(`UPDATE mcp_oauth_grants SET operation_scope_keys=$2 WHERE grant_id=$1`, grantID, scopes)
	candidateWorker := consumer.NewEmailNotificationCandidateWorker(service)
	previousWorker := consumer.NewSlackNotificationCandidateWorker(service)
	enqueue := func(index int) []*river.Job[jobs.DelegatedValidationEmailArgs] {
		t.Helper()
		candidate := &river.Job[jobs.EmailNotificationCandidateArgs]{JobRow: &rivertype.JobRow{}}
		var payload []byte
		require.NoError(t, db.QueryRow(ctx, `SELECT id,kind,queue,args FROM river_job
WHERE args#>>'{candidate,SourceRefs,validation_result_slug}'=$1`, validate(t, index)).Scan(&candidate.ID, &candidate.Kind, &candidate.Queue, &payload))
		require.Equal(t, candidate.Args.Kind(), candidate.Kind)
		require.Equal(t, jobs.EmailNotificationCandidateQueue, candidate.Queue)
		require.NoError(t, json.Unmarshal(payload, &candidate.Args))
		require.True(t, candidate.Args.AllowEmail)
		require.False(t, candidate.Args.AllowSlack)
		old := &river.Job[jobs.SlackNotificationCandidateArgs]{JobRow: candidate.JobRow, Args: jobs.SlackNotificationCandidateArgs(candidate.Args)}
		require.ErrorIs(t, previousWorker.Work(ctx, old), authorization.ErrQueuedDelegationDenied)
		require.NoError(t, candidateWorker.Work(ctx, candidate))
		require.NoError(t, candidateWorker.Work(ctx, candidate))

		rows, err := db.Query(ctx, `SELECT j.id,j.kind,j.queue,j.args,a.grant_id FROM river_job j
JOIN queued_delegated_authorizations a ON a.job_id=j.id
WHERE j.args#>>'{validation_email,record_slug}'=$1 AND j.args#>>'{validation_email,destination_slug}'='fixture-validation-alert'
ORDER BY j.args#>>'{validation_email,recipient_index}'`, candidate.Args.ObservationSlug)
		require.NoError(t, err)
		defer rows.Close()
		var queued []*river.Job[jobs.DelegatedValidationEmailArgs]
		for rows.Next() {
			job := &river.Job[jobs.DelegatedValidationEmailArgs]{JobRow: &rivertype.JobRow{}}
			var retainedGrant int64
			require.NoError(t, rows.Scan(&job.ID, &job.Kind, &job.Queue, &payload, &retainedGrant))
			require.Equal(t, grantID, retainedGrant)
			require.Equal(t, job.Args.Kind(), job.Kind)
			require.Equal(t, jobs.DelegatedValidationEmailQueue, job.Queue)
			require.NotContains(t, string(payload), "@example.test")
			require.NoError(t, json.Unmarshal(payload, &job.Args))
			require.NotNil(t, job.Args.ValidationEmail)
			require.Equal(t, len(queued), job.Args.ValidationEmail.RecipientIndex)
			queued = append(queued, job)
		}
		require.NoError(t, rows.Err())
		require.Len(t, queued, 2)
		require.NotEqual(t, queued[0].Args.AlertDeliveryAttemptSlug, queued[1].Args.AlertDeliveryAttemptSlug)
		return queued
	}

	var sent []string
	var dispatchError error
	var beforeSMTP func()
	smtp := validationSMTPFixture{dispatch: func(ctx context.Context, recipient model.NotificationEmailRecipient, message model.NotificationEmail) error {
		require.True(t, providercall.HasCheck(ctx))
		if beforeSMTP != nil {
			beforeSMTP()
		}
		if err := providercall.CheckDispatch(ctx); err != nil {
			return err
		}
		require.NotEmpty(t, message.RecordSlug)
		sent = append(sent, recipient.Email)
		return dispatchError
	}}
	native, worker := consumer.NewEmailSendWorkers(smtp, nil, slog.New(slog.DiscardHandler),
		consumer.WithValidationEmailProcessor(service), consumer.WithEmailSendLimiter(unlimitedSMTPFixture{}))

	first := enqueue(0)
	old := &river.Job[jobs.EmailSendArgs]{JobRow: first[0].JobRow, Args: jobs.EmailSendArgs(first[0].Args)}
	require.ErrorIs(t, native.Work(ctx, old), authorization.ErrQueuedDelegationDenied)
	require.NoError(t, worker.Work(ctx, first[0]))
	require.NoError(t, worker.Work(ctx, first[0]))
	require.NoError(t, worker.Work(ctx, first[1]))
	require.Equal(t, []string{"first@example.test", "second@example.test"}, sent)

	retry := enqueue(1)
	dispatchError = &textproto.Error{Code: 451, Msg: "synthetic transient refusal"}
	var snooze *rivertype.JobSnoozeError
	require.ErrorAs(t, worker.Work(ctx, retry[0]), &snooze)
	exec(`UPDATE alert_delivery_attempts SET retry_after_at=now()-interval '1 second' WHERE organization_id=10 AND slug=$1`, retry[0].Args.AlertDeliveryAttemptSlug)
	dispatchError = nil
	require.NoError(t, worker.Work(ctx, retry[0]))
	dispatchError = io.ErrUnexpectedEOF
	require.ErrorContains(t, worker.Work(ctx, retry[1]), "may have occurred")
	require.NoError(t, worker.Work(ctx, retry[1]))
	require.Len(t, sent, 5, "an ambiguous SMTP outcome cannot be sent again")
	dispatchError = nil

	denied := enqueue(0)
	leased := enqueue(1)[0]
	exec(`UPDATE alert_delivery_attempts SET job_state='running', delivery_lease_until=now()+interval '1 minute'
WHERE organization_id=10 AND slug=$1`, leased.Args.AlertDeliveryAttemptSlug)
	beforeSMTP = func() { exec(`UPDATE mcp_oauth_grants SET revoked_at=now() WHERE grant_id=$1`, grantID) }
	require.ErrorContains(t, worker.Work(ctx, denied[0]), "refused before dispatch")
	beforeSMTP = nil
	exec(`UPDATE mcp_oauth_grants SET revoked_at=NULL WHERE grant_id=$1`, grantID)
	exec(`UPDATE alert_destinations SET non_secret_config='{"recipients":["different@example.test"]}'
WHERE organization_id=10 AND slug='fixture-validation-alert'`)
	require.ErrorIs(t, worker.Work(ctx, denied[1]), authorization.ErrQueuedAuthorityLost)
	var status, jobState, category string
	require.NoError(t, db.QueryRow(ctx, `SELECT status,job_state,error_category FROM alert_delivery_attempts
WHERE organization_id=10 AND slug=$1`, denied[1].Args.AlertDeliveryAttemptSlug).Scan(&status, &jobState, &category))
	require.Equal(t, "failed", status)
	require.Equal(t, "cancelled", jobState)
	require.Equal(t, "authorization_lost", category)
	require.ErrorAs(t, worker.Work(ctx, leased), &snooze)
	require.NoError(t, db.QueryRow(ctx, `SELECT job_state FROM alert_delivery_attempts
WHERE organization_id=10 AND slug=$1`, leased.Args.AlertDeliveryAttemptSlug).Scan(&jobState))
	require.Equal(t, "running", jobState)
	exec(`UPDATE alert_delivery_attempts SET delivery_lease_until=now()-interval '1 second'
WHERE organization_id=10 AND slug=$1`, leased.Args.AlertDeliveryAttemptSlug)
	require.ErrorIs(t, worker.Work(ctx, leased), authorization.ErrQueuedAuthorityLost)
	require.NoError(t, db.QueryRow(ctx, `SELECT status,job_state,error_category FROM alert_delivery_attempts
WHERE organization_id=10 AND slug=$1`, leased.Args.AlertDeliveryAttemptSlug).Scan(&status, &jobState, &category))
	require.Equal(t, "failed", status)
	require.Equal(t, "cancelled", jobState)
	require.Equal(t, "result_unverified", category)
	require.Len(t, sent, 5)
}
