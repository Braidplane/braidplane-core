package e2e

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	"github.com/Braidplane/braidplane-core/service/notificationsvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

type queuedSlackTest struct {
	send func(context.Context, slug.Slug, slug.Slug, string) error
}

func (s *queuedSlackTest) Send(ctx context.Context, org, connection slug.Slug, message string) error {
	return s.send(ctx, org, connection, message)
}

func checkQueuedAlertTests(t *testing.T, db *pgxpool.Pool, service notificationsvc.Service, slack *queuedSlackTest,
	request func(*testing.T, string, string, string, string, int) string,
	issueToken func(*testing.T, slug.Slug, mcpauthsvc.ConsentDecision) mcpauthsvc.TokenPair,
	machineToken string,
) {
	t.Helper()
	_, err := db.Exec(t.Context(), `
INSERT INTO alert_destinations (id,organization_id,slug,name,type,non_secret_config) VALUES
    (981,10,'queued-email-alert','Test Email','email','{"recipients":["a@example.test","b@example.test"]}'),
    (982,10,'queued-slack-alert','Test Slack','slack','{"connection_slug":"test-connection"}');
INSERT INTO roles (id,organization_id,name,slug) VALUES (981,10,'Alert tester','alert-tester');
INSERT INTO permissions (resource,action) VALUES ('alert_destinations','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 981,id FROM permissions WHERE (resource,action)=('alert_destinations','update');
INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
VALUES (10,19,981,'resource','alert_destinations',981),(10,19,981,'resource','alert_destinations',982);
INSERT INTO authorization_scoped_grants (organization_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,15,981,'resource','alert_destinations',982);
`)
	require.NoError(t, err)
	tester, ok := service.(consumer.DelegatedAlertTester)
	require.True(t, ok)
	for _, name := range []string{"email recipients", "email timeout", "slack success", "changed destination", "revoked while sending", "slack timeout", "slack rate limited"} {
		t.Run(name, func(t *testing.T) {
			destination := "queued-slack-alert"
			count := 1
			isEmail := strings.HasPrefix(name, "email ")
			if isEmail {
				destination, count = "queued-email-alert", 2
			}
			path := "/organizations/first/alert-destinations/" + destination + "/test"
			reader := issueToken(t, "first", mcpauthsvc.ConsentReadOnly).AccessToken
			token := issueToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
			if name == "slack success" {
				token = machineToken
			}
			request(t, http.MethodPost, path, reader, "", http.StatusForbidden)
			request(t, http.MethodPost, strings.Replace(path, "/first/", "/second/", 1), token, "", http.StatusUnauthorized)
			require.Contains(t, request(t, http.MethodPost, path, token, "", http.StatusAccepted), "alert_destination_test")
			rows, err := db.Query(t.Context(), `
SELECT j.id,j.args,j.queue FROM river_job j JOIN queued_delegated_authorizations a ON a.job_id=j.id
WHERE j.kind='alert_destination_test' AND a.credential_hash=$1 ORDER BY j.id`, oauthflow.HashState(token))
			require.NoError(t, err)
			defer rows.Close()
			var pending []*river.Job[jobs.AlertTestArgs]
			for rows.Next() {
				job := &river.Job[jobs.AlertTestArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
				require.NoError(t, rows.Scan(&job.ID, &job.EncodedArgs, &job.Queue))
				require.Equal(t, jobs.DelegatedAlertTestQueue, job.Queue)
				require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
				require.NotContains(t, string(job.EncodedArgs), "@example.test")
				require.NotContains(t, string(job.EncodedArgs), "test-connection")
				pending = append(pending, job)
			}
			require.NoError(t, rows.Err())
			require.Len(t, pending, count)
			if name == "changed destination" {
				_, err := db.Exec(t.Context(), `UPDATE alert_destinations SET non_secret_config='{"connection_slug":"replacement"}' WHERE id=982`)
				require.NoError(t, err)
				t.Cleanup(func() {
					_, err := db.Exec(context.WithoutCancel(t.Context()), `UPDATE alert_destinations SET non_secret_config='{"connection_slug":"test-connection"}' WHERE id=982`)
					require.NoError(t, err)
				})
			}
			var addresses []string
			slackCalls := 0
			slack.send = func(ctx context.Context, org, connection slug.Slug, message string) error {
				slackCalls++
				require.Equal(t, slug.Slug("first"), org)
				require.Equal(t, slug.Slug("test-connection"), connection)
				require.Contains(t, message, "Test Slack")
				switch name {
				case "revoked while sending":
					_, err := db.Exec(ctx, `UPDATE mcp_oauth_grants SET revoked_at=clock_timestamp()
                       WHERE grant_id=(SELECT grant_id FROM mcp_oauth_credentials WHERE credential_hash=$1)`, oauthflow.HashState(token))
					require.NoError(t, err)
				case "slack timeout":
					return &notificationsvc.DeliveryError{Category: "provider_unavailable", Retryable: true}
				case "slack rate limited":
					return &notificationsvc.DeliveryError{Category: "rate_limited", Retryable: true, RetryAfter: time.Minute}
				}
				return nil
			}
			t.Cleanup(func() { slack.send = nil })
			worker := consumer.NewAlertTestWorker(tester, func(_ context.Context, recipient model.NotificationEmailRecipient, notification model.NotificationEmail) error {
				addresses = append(addresses, recipient.Email)
				require.Contains(t, notification.Summary, "queued-email-alert")
				if name == "email timeout" {
					return context.DeadlineExceeded
				}
				return nil
			})
			for _, job := range pending {
				err := worker.Work(t.Context(), job)
				switch name {
				case "changed destination":
					require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
					require.ErrorAs(t, err, new(*river.JobCancelError))
				case "revoked while sending", "slack timeout", "email timeout":
					require.ErrorIs(t, err, notificationsvc.ErrAlertTestResultUnverified)
					require.ErrorAs(t, err, new(*river.JobCancelError))
				case "slack rate limited":
					var snooze *river.JobSnoozeError
					require.ErrorAs(t, err, &snooze)
					require.Equal(t, time.Minute, snooze.Duration)
				default:
					require.NoError(t, err)
				}
			}
			if isEmail {
				require.Equal(t, []string{"a@example.test", "b@example.test"}, addresses)
			} else {
				require.Empty(t, addresses)
			}
			if !isEmail && name != "changed destination" {
				require.Equal(t, 1, slackCalls)
			} else {
				require.Zero(t, slackCalls)
			}
		})
	}
}
