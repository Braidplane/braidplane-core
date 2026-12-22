package notificationsvc

import (
	"context"
	"fmt"
	"net/textproto"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/executiondelivery"
	"github.com/Braidplane/braidplane-core/pkg/queue"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/postgres"
	repo "github.com/Braidplane/braidplane-core/postgres/notifications"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

func TestValidationEmailAttemptDiagnostics(t *testing.T) {
	const private = "recipient@example.com private SMTP detail"
	temporary := fmt.Errorf("send: %w", &textproto.Error{Code: 451, Msg: private})
	now := time.Unix(100, 0).UTC()
	for _, tc := range []struct {
		name              string
		reply             error
		attempt           int
		category, message string
		retry             bool
	}{
		{"accepted", nil, 1, "", "", false},
		{"temporary", temporary, 2, "smtp_rejected", "SMTP temporarily refused delivery", true},
		{"permanent", &textproto.Error{Code: 550, Msg: private}, 1, "smtp_rejected", "SMTP refused delivery", false},
		{"dependency", executiondelivery.MarkNotExecuted(fmt.Errorf("%s", private)), 2, "dependency_unavailable", "An email delivery dependency is unavailable", true},
		{"revoked", authorization.ErrQueuedAuthorityLost, 1, "authorization_lost", "Delegated email delivery was refused before dispatch", false},
		{"ambiguous", fmt.Errorf("%s", private), 1, "result_unverified", "Email delivery may have occurred before its result could be verified", false},
		{"limit", temporary, 10, "retry_exhausted", "Notification delivery retry limit reached", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var saved []repo.FinishConnectionDeliveryParams
			svc := newTestServiceWithClock(&fakeNotificationsRepo{finishConnectionDeliveryFn: func(_ context.Context, _ postgres.DBTX, p repo.FinishConnectionDeliveryParams) error {
				saved = append(saved, p)
				return nil
			}}, testutil.FakeClock{NowFn: func() time.Time { return now }}).(*service)
			claim := repo.ConnectionDeliveryClaim{Slug: "attempt", ProviderAttempt: tc.attempt}
			err := svc.finishNotificationClaim(t.Context(), "org", model.AlertDestinationTypeEmail, claim, classifyValidationEmailDelivery(tc.reply))
			require.Len(t, saved, 1)
			p := saved[0]
			require.Equal(t, claim.Slug, p.AttemptSlug)
			require.Equal(t, tc.attempt, p.ProviderAttempt)
			require.Equal(t, model.AlertDestinationTypeEmail, p.DestinationType)
			if tc.reply == nil {
				require.NoError(t, err)
				require.Equal(t, model.AlertDeliveryAttemptStatusSent, p.Status)
				require.Equal(t, "completed", p.JobState)
				require.Nil(t, p.ErrorMessage)
				require.Nil(t, p.ErrorCategory)
			} else {
				var delivery *DeliveryError
				require.ErrorAs(t, err, &delivery)
				require.Equal(t, tc.retry, delivery.Retryable)
				require.EqualError(t, err, tc.message)
				require.Equal(t, model.AlertDeliveryAttemptStatusFailed, p.Status)
				require.Equal(t, &tc.category, p.ErrorCategory)
				require.Equal(t, &tc.message, p.ErrorMessage)
			}
			if tc.retry {
				deadline := now.Add(time.Minute)
				require.Equal(t, "retryable", p.JobState)
				require.Equal(t, &deadline, p.RetryAfterAt)
				require.JSONEq(t, `{"retry_at":"1970-01-01T00:02:40Z"}`, string(p.ProviderResponseMetadata))
			} else {
				if tc.reply != nil {
					require.Equal(t, "cancelled", p.JobState)
				}
				require.Nil(t, p.RetryAfterAt)
				require.JSONEq(t, `{}`, string(p.ProviderResponseMetadata))
			}
		})
	}
}

type validationEmailAdmission func(jobs.EmailSendArgs) (queue.QueuedJob, error)

func (f validationEmailAdmission) EnqueueDelegatedValidationEmail(_ context.Context, _ postgres.DBTX, args jobs.EmailSendArgs) (queue.QueuedJob, error) {
	return f(args)
}

func TestValidationEmailEnqueueRequiresBinding(t *testing.T) {
	failure := fmt.Errorf("admission failed")
	for _, tc := range []struct {
		name, config   string
		queueErr, want error
		calls          int
	}{
		{"invalid recipients", `{}`, nil, ErrInvalidInput, 0},
		{"queue rejected", alertTestRecipients, failure, failure, 1},
		{"missing authorization", alertTestRecipients, nil, authorization.ErrQueuedDelegationDenied, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			params := NotificationDeliveryJobParams{OrgSlug: "org", RecordSlug: "notice", DestinationSlug: "alerts", AlertPolicySlug: "failures"}
			source := pinnedValidationDelivery().ValidationSlack.ValidationAlertDelivery
			producer := validationEmailAdmission(func(args jobs.EmailSendArgs) (queue.QueuedJob, error) {
				calls++
				require.True(t, args.Delegated)
				require.NotEmpty(t, args.AlertDeliveryAttemptSlug)
				require.Equal(t, jobs.EmailTypeNotification, args.Type)
				require.Equal(t, params.OrgSlug, args.OrganizationSlug)
				require.Equal(t, &jobs.ValidationEmailDelivery{ValidationAlertDelivery: source, RecordSlug: params.RecordSlug, DestinationSlug: params.DestinationSlug, AlertPolicySlug: params.AlertPolicySlug, RecipientIndex: 0}, args.ValidationEmail)
				return queue.QueuedJob{ID: 1}, tc.queueErr
			})
			job, err := (&service{}).enqueueValidationEmailRecipients(t.Context(), nil, producer, params, source, &repo.AlertDestination{NonSecretConfig: []byte(tc.config)}, authorization.QueuedChildAuthorization{})
			require.ErrorIs(t, err, tc.want)
			require.Zero(t, job)
			require.Equal(t, tc.calls, calls)
		})
	}
}
