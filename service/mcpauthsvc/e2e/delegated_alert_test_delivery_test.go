package e2e

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/slack"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/datasourcee2e"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	slackcredentials "github.com/Braidplane/braidplane-core/service/credentialssvc/provider/slack"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	"github.com/Braidplane/braidplane-core/service/notificationsvc"
	slacknotifications "github.com/Braidplane/braidplane-core/service/notificationsvc/provider/slack"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	transport "github.com/Braidplane/braidplane-core/transport/http"
)

type queuedSlackTest struct {
	credentials  credentialssvc.Service
	adapter      *slacknotifications.Adapter
	send         func(*http.Request) (*http.Response, error)
	afterRelease func(context.Context)
}

const alertFixtureWebhook = "https://hooks.slack.com/services/TFIXTURE/BFIXTURE/synthetic-alert-secret"

func newQueuedSlackTest(t *testing.T, db *pgxpool.Pool) *queuedSlackTest {
	t.Helper()
	fixture := &queuedSlackTest{}
	client := &http.Client{Transport: fixture}
	provider, err := slackcredentials.New(slack.Config{
		ClientID: "synthetic-client", ClientSecret: "synthetic-client-secret",
		RedirectURL: "https://issuer.example.test/oauth/slack", HTTPClient: client,
	})
	require.NoError(t, err)
	fixture.credentials = datasourcee2e.NewStack(t, db, credentialssvc.ProviderRegistry{"slack": provider}).Credentials
	fixture.adapter = slacknotifications.New(fixture, slack.NewWebhookClient(client))
	return fixture
}

func (s *queuedSlackTest) ResolveRuntimeCredential(ctx context.Context, params credentialssvc.ResolveRuntimeCredentialParams) (credentialssvc.RuntimeCredential, error) {
	credential, err := s.credentials.ResolveRuntimeCredential(ctx, params)
	if err == nil && s.afterRelease != nil {
		s.afterRelease(ctx)
	}
	return credential, err
}

func (s *queuedSlackTest) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.String() == "https://slack.com/api/oauth.v2.access" {
		body := `{"ok":true,"access_token":"synthetic-install","scope":"incoming-webhook","team":{"id":"TFIXTURE"},"incoming_webhook":{"channel_id":"BFIXTURE","url":"` + alertFixtureWebhook + `"}}`
		return alertFixtureResponse(http.StatusOK, body), nil
	}
	if s.send == nil {
		return nil, xerror.Unexpected().Detail("unexpected Slack alert request")
	}
	return s.send(req)
}

func alertFixtureResponse(status int, content string) *http.Response {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(content)), Header: make(http.Header)}
}

func checkQueuedAlertTests(t *testing.T, db *pgxpool.Pool, service notificationsvc.Service, slack *queuedSlackTest,
	request func(*testing.T, string, string, string, string, int) string,
	issueToken func(*testing.T, slug.Slug, mcpauthsvc.ConsentDecision) mcpauthsvc.TokenPair,
	machineToken string,
	server *transport.Server, tokens *mcpauthsvc.TokenService,
) {
	t.Helper()
	owner := credentialssvc.CredentialOwner{Kind: credentialssvc.CredentialOwnerKindNotificationConnection, OrgSlug: "first", NotificationConnectionSlug: "test-connection"}
	_, err := slack.credentials.CreateNotificationConnection(t.Context(), credentialssvc.CreateNotificationConnectionParams{
		OrgSlug: owner.OrgSlug, Slug: owner.NotificationConnectionSlug, Name: "Synthetic alert connection", Provider: "slack",
	})
	require.NoError(t, err)
	install, err := slack.credentials.ConnectNotificationConnection(t.Context(), owner, model.SystemEventActor())
	require.NoError(t, err)
	_, err = slack.credentials.CompleteOAuthCallback(t.Context(), credentialssvc.CompleteOAuthCallbackParams{
		Provider: "slack", State: install.State, Code: "synthetic-code",
	})
	require.NoError(t, err)
	_, err = db.Exec(t.Context(), `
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
	t.Run("large mailing list receipt", func(t *testing.T) {
		const count = 1500
		_, err := db.Exec(t.Context(), `
			UPDATE alert_destinations SET non_secret_config = (
			    SELECT jsonb_build_object('recipients', jsonb_agg(format('recipient-%s@example.test', n)))
			    FROM generate_series(1, $1::integer) n)
			WHERE id = 981`, count)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(t.Context()), `UPDATE alert_destinations
			    SET non_secret_config='{"recipients":["a@example.test","b@example.test"]}' WHERE id=981`)
			require.NoError(t, err)
		})
		token := issueToken(t, "first", mcpauthsvc.ConsentReadWrite).AccessToken
		call := newMCPFixtureCallWithTimeout(t, server, tokens, "2026-07-28", 15*time.Second)
		body := mcpStructuredResult(t, call(token, "test_alert_destination", `{"path":{"alert_destination_slug":"queued-email-alert"}}`, http.StatusOK))
		require.JSONEq(t, `{"status":"accepted","destination_slug":"queued-email-alert","destination_type":"email","recipient_count":1500,"diagnostics_persisted":false}`, body)
		var enqueued, recipients, exact int
		require.NoError(t, db.QueryRow(t.Context(), `
			SELECT count(*), count(DISTINCT job.args->>'recipient_index'),
			    count(*) FILTER (WHERE authority.cleanup_job_id = job.id AND authority.request_digest =
			        encode(sha256(convert_to(job.args::text, 'UTF8')), 'hex'))
			FROM river_job job JOIN queued_delegated_authorizations authority ON authority.job_id=job.id
			WHERE job.kind='alert_destination_test' AND authority.credential_hash=$1`,
			oauthflow.HashState(token)).Scan(&enqueued, &recipients, &exact))
		require.Equal(t, count, enqueued)
		require.Equal(t, count, recipients)
		require.Equal(t, count, exact)
	})
	tester, ok := service.(consumer.DelegatedAlertTester)
	require.True(t, ok)
	for _, name := range []string{
		"email recipients", "email timeout", "email revoked between recipients", "slack success", "changed destination",
		"credential revised after enqueue", "credential revised after release", "revoked after release", "revoked while sending", "slack timeout", "slack rate limited",
	} {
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
			var result string
			fromMCP := false
			switch name {
			case "email recipients", "slack success", "revoked after release":
				fromMCP = true
				const tool = "test_alert_destination"
				protocol := "2026-07-28"
				if name == "slack success" {
					protocol = "2025-11-25"
				}
				call := newMCPFixtureCallForVersion(t, server, tokens, protocol)
				args := fmt.Sprintf(`{"path":{"alert_destination_slug":%q}}`, destination)
				requireMCPErrorCode(t, call(reader, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
				if name == "slack success" {
					requireMCPErrorCode(t, call(token, tool, `{"path":{"alert_destination_slug":"queued-email-alert"}}`, http.StatusOK), "AUTH_FORBIDDEN")
				}
				result = mcpStructuredResult(t, call(token, tool, args, http.StatusOK))
			default:
				result = request(t, http.MethodPost, path, token, "", http.StatusAccepted)
			}
			var received api.AlertDestinationTestResponse
			require.NoError(t, json.Unmarshal([]byte(result), &received))
			require.Equal(t, "accepted", received.Status)
			require.Equal(t, destination, received.DestinationSlug)
			require.Equal(t, count, received.RecipientCount)
			require.False(t, received.DiagnosticsPersisted)
			if fromMCP {
				require.NotContains(t, result, "enqueued_jobs")
			} else {
				require.Len(t, received.EnqueuedJobs, count)
			}
			require.NotContains(t, result, "@example.test")
			require.NotContains(t, result, "synthetic-alert-secret")
			rows, err := db.Query(t.Context(), `
SELECT j.id,j.args,j.queue,j.max_attempts FROM river_job j JOIN queued_delegated_authorizations a ON a.job_id=j.id
WHERE j.kind='alert_destination_test' AND a.credential_hash=$1 ORDER BY j.id`, oauthflow.HashState(token))
			require.NoError(t, err)
			defer rows.Close()
			var pending []*river.Job[jobs.AlertTestArgs]
			for rows.Next() {
				job := &river.Job[jobs.AlertTestArgs]{JobRow: &rivertype.JobRow{Attempt: 1}}
				require.NoError(t, rows.Scan(&job.ID, &job.EncodedArgs, &job.Queue, &job.MaxAttempts))
				require.Equal(t, jobs.DelegatedAlertTestQueue, job.Queue)
				require.Equal(t, 1, job.MaxAttempts)
				require.NoError(t, json.Unmarshal(job.EncodedArgs, &job.Args))
				require.NotContains(t, string(job.EncodedArgs), "@example.test")
				require.NotContains(t, string(job.EncodedArgs), "test-connection")
				require.NotContains(t, string(job.EncodedArgs), "synthetic-alert-secret")
				if isEmail {
					require.Empty(t, job.Args.CredentialRevision)
				} else {
					require.Len(t, job.Args.CredentialRevision, 64)
				}
				pending = append(pending, job)
			}
			require.NoError(t, rows.Err())
			require.Len(t, pending, count)
			revoke := func(ctx context.Context) {
				_, err := db.Exec(ctx, `UPDATE mcp_oauth_grants SET revoked_at=clock_timestamp()
                    WHERE grant_id=(SELECT grant_id FROM mcp_oauth_credentials WHERE credential_hash=$1)`, oauthflow.HashState(token))
				require.NoError(t, err)
			}
			reviseCredential := func(ctx context.Context) {
				_, err := db.Exec(ctx, `UPDATE credentials SET updated_at=clock_timestamp()
					WHERE id=(SELECT credential_id FROM notification_connections WHERE organization_id=10 AND slug='test-connection')`)
				require.NoError(t, err)
			}
			switch name {
			case "credential revised after enqueue":
				reviseCredential(t.Context())
			case "credential revised after release":
				slack.afterRelease = reviseCredential
			case "revoked after release":
				slack.afterRelease = revoke
			}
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
			slack.send = func(req *http.Request) (*http.Response, error) {
				slackCalls++
				require.Equal(t, http.MethodPost, req.Method)
				require.Equal(t, sha256.Sum256([]byte(alertFixtureWebhook)), sha256.Sum256([]byte(req.URL.String())), "webhook must match the saved Slack installation")
				body, err := io.ReadAll(req.Body)
				require.NoError(t, err)
				require.Contains(t, string(body), "Test Slack")
				switch name {
				case "revoked while sending":
					revoke(req.Context())
				case "slack timeout":
					return nil, context.DeadlineExceeded
				case "slack rate limited":
					response := alertFixtureResponse(http.StatusTooManyRequests, "")
					response.Header.Set("Retry-After", "60")
					return response, nil
				}
				return alertFixtureResponse(http.StatusOK, "ok"), nil
			}
			t.Cleanup(func() { slack.send, slack.afterRelease = nil, nil })
			worker := consumer.NewAlertTestWorker(tester, func(_ context.Context, recipient model.NotificationEmailRecipient, notification model.NotificationEmail) error {
				addresses = append(addresses, recipient.Email)
				require.Contains(t, notification.Summary, "queued-email-alert")
				if name == "email timeout" {
					return context.DeadlineExceeded
				}
				return nil
			})
			if name == "slack success" {
				replay := *pending[0]
				row := *replay.JobRow
				replay.JobRow = &row
				replay.Attempt, replay.MaxAttempts = 2, 2
				err := worker.Work(t.Context(), &replay)
				require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
				require.Zero(t, slackCalls)
			}
			for index, job := range pending {
				if name == "email revoked between recipients" && index == 1 {
					revoke(t.Context())
					err := worker.Work(t.Context(), job)
					require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
					require.ErrorAs(t, err, new(*river.JobCancelError))
					break
				}
				err := worker.Work(t.Context(), job)
				switch name {
				case "changed destination", "credential revised after enqueue", "credential revised after release", "revoked after release":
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
				want := []string{"a@example.test", "b@example.test"}
				if name == "email revoked between recipients" {
					want = want[:1]
				}
				require.Equal(t, want, addresses)
			} else {
				require.Empty(t, addresses)
			}
			switch name {
			case "slack success", "revoked while sending", "slack timeout", "slack rate limited":
				require.Equal(t, 1, slackCalls)
			default:
				require.Zero(t, slackCalls)
			}
		})
	}
}
