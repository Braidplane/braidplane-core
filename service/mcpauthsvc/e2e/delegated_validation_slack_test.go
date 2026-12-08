package e2e

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/notificationsvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

func checkDelegatedValidationSlack(t *testing.T, db *pgxpool.Pool, writer, path, deploymentArgs string,
	request func(*testing.T, string, string, string, string, int) string, calls []mcpFixtureCall,
	service notificationsvc.Service, slack *queuedSlackTest, grantID int64, scopes []string,
	validation func(string) string, loadCandidate func(string) *river.Job[jobs.DelegatedNotificationCandidateArgs],
) {
	t.Helper()
	ctx := t.Context()
	owner := credentialssvc.CredentialOwner{
		Kind: credentialssvc.CredentialOwnerKindNotificationConnection, OrgSlug: "first", NotificationConnectionSlug: "fixture-validation-slack",
	}
	_, err := slack.credentials.CreateNotificationConnection(ctx, credentialssvc.CreateNotificationConnectionParams{
		OrgSlug: owner.OrgSlug, Slug: owner.NotificationConnectionSlug, Name: "Synthetic validation Slack", Provider: "slack",
	})
	require.NoError(t, err)
	install, err := slack.credentials.ConnectNotificationConnection(ctx, owner, model.SystemEventActor())
	require.NoError(t, err)
	_, err = slack.credentials.CompleteOAuthCallback(ctx, credentialssvc.CompleteOAuthCallbackParams{
		Provider: "slack", State: install.State, Code: "synthetic-validation-code",
	})
	require.NoError(t, err)
	_, err = db.Exec(ctx, `INSERT INTO permissions(resource,action) VALUES ('alert_destinations','read'),('alert_policies','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions(role_id,permission_id) SELECT 129,id FROM permissions
WHERE resource IN ('alert_destinations','alert_policies') AND action='read';
WITH destination AS (
    INSERT INTO alert_destinations(organization_id,slug,name,type,non_secret_config)
    VALUES(10,'fixture-validation-slack','Validation Slack','slack','{"connection_slug":"fixture-validation-slack"}') RETURNING id
)
INSERT INTO alert_policy_destinations(organization_id,alert_policy_id,destination_id)
SELECT 10,policy.id,destination.id FROM alert_policies policy CROSS JOIN destination
WHERE policy.organization_id=10 AND policy.slug='fixture-validation-alert';`)
	require.NoError(t, err)
	t.Cleanup(func() {
		slack.send, slack.afterRelease = nil, nil
		_, err := db.Exec(context.WithoutCancel(ctx), `DELETE FROM alert_policy_destinations binding USING alert_destinations destination
WHERE binding.destination_id=destination.id AND destination.organization_id=10 AND destination.slug='fixture-validation-slack';
DELETE FROM alert_destinations WHERE organization_id=10 AND slug='fixture-validation-slack';
DELETE FROM role_permissions rp USING permissions p WHERE rp.role_id=129 AND rp.permission_id=p.id
 AND p.resource IN ('alert_destinations','alert_policies') AND p.action='read';`)
		require.NoError(t, err)
	})
	sends := 0
	slack.send = func(req *http.Request) (*http.Response, error) {
		sends++
		require.Equal(t, alertFixtureWebhook, req.URL.String())
		body, err := io.ReadAll(req.Body)
		require.NoError(t, err)
		require.Contains(t, string(body), "Validation result:")
		require.NotContains(t, string(body), "synthetic-alert-secret")
		return alertFixtureResponse(http.StatusOK, "ok"), nil
	}
	inAppWorker := consumer.NewDelegatedNotificationCandidateWorker(service)
	candidateWorker := consumer.NewSlackNotificationCandidateWorker(service)
	deliveryWorker := consumer.NewDelegatedNotificationDeliveryWorker(service, slog.New(slog.DiscardHandler))
	enqueue := func(raw string) *river.Job[jobs.SlackNotificationCandidateArgs] {
		t.Helper()
		validationSlug := validation(raw)
		job := &river.Job[jobs.SlackNotificationCandidateArgs]{JobRow: &rivertype.JobRow{}}
		var payload []byte
		require.NoError(t, db.QueryRow(ctx, `SELECT id,kind,queue,args FROM river_job
WHERE args#>>'{candidate,SourceRefs,validation_result_slug}'=$1`, validationSlug).Scan(&job.ID, &job.Kind, &job.Queue, &payload))
		require.Equal(t, job.Args.Kind(), job.Kind)
		require.Equal(t, jobs.SlackNotificationCandidateQueue, job.Queue)
		require.NoError(t, json.Unmarshal(payload, &job.Args))
		require.True(t, job.Args.AllowSlack)
		legacy := &river.Job[jobs.DelegatedNotificationCandidateArgs]{JobRow: job.JobRow, Args: jobs.DelegatedNotificationCandidateArgs(job.Args)}
		require.ErrorIs(t, inAppWorker.Work(ctx, legacy), authorization.ErrQueuedDelegationDenied)
		require.NoError(t, candidateWorker.Work(ctx, job))
		var emails int
		require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM river_job WHERE kind='notification_delivery_delegated' AND queue='notification_delivery_delegated'
 AND args->>'record_slug'=$1 AND args->>'destination_slug'='fixture-validation-alert'`, job.Args.ObservationSlug).Scan(&emails))
		require.Zero(t, emails)
		return job
	}
	loadDelivery := func(candidate *river.Job[jobs.SlackNotificationCandidateArgs]) *river.Job[jobs.DelegatedNotificationDeliveryArgs] {
		t.Helper()
		job := &river.Job[jobs.DelegatedNotificationDeliveryArgs]{JobRow: &rivertype.JobRow{}}
		var payload []byte
		var retainedGrant int64
		require.NoError(t, db.QueryRow(ctx, `SELECT job.id,job.args,authority.grant_id
FROM river_job job JOIN queued_delegated_authorizations authority ON authority.job_id=job.id
WHERE job.kind='notification_delivery_delegated' AND job.queue='notification_delivery_delegated' AND args->>'record_slug'=$1 AND args->>'destination_slug'='fixture-validation-slack'`,
			candidate.Args.ObservationSlug).Scan(&job.ID, &payload, &retainedGrant))
		require.Equal(t, grantID, retainedGrant)
		require.NoError(t, json.Unmarshal(payload, &job.Args))
		require.True(t, job.Args.Delegated)
		require.NotNil(t, job.Args.ValidationSlack)
		return job
	}
	run := func(index int) *river.Job[jobs.DelegatedNotificationDeliveryArgs] {
		return loadDelivery(enqueue(mcpStructuredResult(t, calls[index](writer, "revalidate_pipeline", deploymentArgs, http.StatusOK))))
	}
	slackScope := authorization.DelegationScopeKey(authorization.SourceDelegatedUser, authorization.OperationDeliverValidationSlackNotification)
	require.Contains(t, scopes, slackScope)
	_, err = db.Exec(ctx, "UPDATE mcp_oauth_grants SET operation_scope_keys=array_remove(operation_scope_keys,$2) WHERE grant_id=$1", grantID, slackScope)
	require.NoError(t, err)
	withoutConsent := loadCandidate(validation(request(t, http.MethodPost, path, writer, "", http.StatusOK)))
	require.NoError(t, inAppWorker.Work(ctx, withoutConsent))
	var count int
	require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM river_job WHERE kind='notification_delivery_delegated' AND queue='notification_delivery_delegated' AND args->>'record_slug'=$1`,
		withoutConsent.Args.ObservationSlug).Scan(&count))
	require.Zero(t, count)
	_, err = db.Exec(ctx, "UPDATE mcp_oauth_grants SET operation_scope_keys=$2 WHERE grant_id=$1", grantID, scopes)
	require.NoError(t, err)

	live := run(0)
	repeat := run(1)
	require.NotEqual(t, live.Args.RecordSlug, repeat.Args.RecordSlug)
	downgraded := *live
	downgraded.Args.Delegated, downgraded.Args.ValidationSlack = false, nil
	require.ErrorIs(t, deliveryWorker.Work(ctx, &downgraded), authorization.ErrQueuedDelegationDenied)
	require.NoError(t, deliveryWorker.Work(ctx, live))
	require.NoError(t, deliveryWorker.Work(ctx, live))
	require.Equal(t, 1, sends, "replaying a verified attempt cannot send a duplicate")
	require.NoError(t, deliveryWorker.Work(ctx, repeat))
	require.Equal(t, 2, sends, "a repeat validation has its own observation and send")

	stale := run(1)
	_, err = db.Exec(ctx, "UPDATE alert_destinations SET updated_at=updated_at+interval '1 second' WHERE organization_id=10 AND slug='fixture-validation-slack'")
	require.NoError(t, err)
	require.ErrorIs(t, deliveryWorker.Work(ctx, stale), authorization.ErrQueuedAuthorityLost)
	require.Equal(t, 2, sends)
	revoke := loadDelivery(enqueue(request(t, http.MethodPost, path, writer, "", http.StatusOK)))
	slack.afterRelease = func(ctx context.Context) {
		slack.afterRelease = nil
		_, err := db.Exec(ctx, "UPDATE mcp_oauth_grants SET revoked_at=now() WHERE grant_id=$1", grantID)
		require.NoError(t, err)
	}
	err = deliveryWorker.Work(ctx, revoke)
	require.ErrorContains(t, err, "refused before dispatch")
	require.Equal(t, 2, sends)
	_, err = db.Exec(ctx, "UPDATE mcp_oauth_grants SET revoked_at=NULL WHERE grant_id=$1", grantID)
	require.NoError(t, err)

	expired := run(0)
	_, err = db.Exec(ctx, `INSERT INTO alert_delivery_attempts(organization_id,slug,notification_record_id,alert_policy_id,destination_id,
 destination_type,status,provider_attempt,job_kind,job_queue,job_state,queued_at,delivery_lease_until)
SELECT 10,'fixture-expired-slack',record.id,policy.id,dest.id,'slack','queued',1,'notification_delivery','notification_delivery','running',now(),now()-interval '1 minute'
FROM notification_records record,alert_policies policy,alert_destinations dest
WHERE record.organization_id=10 AND record.slug=$1 AND policy.organization_id=10 AND policy.slug='fixture-validation-alert'
 AND dest.organization_id=10 AND dest.slug='fixture-validation-slack'`, expired.Args.RecordSlug)
	require.NoError(t, err)
	require.ErrorContains(t, deliveryWorker.Work(ctx, expired), "result could be verified")
	require.Equal(t, 2, sends, "an ambiguous expired attempt must not send again")

	replaced := run(1)
	_, err = db.Exec(ctx, `UPDATE pipeline_validation_results SET created_at=created_at+interval '1 minute'
WHERE project_id=11 AND validation_slug=$1`, replaced.Args.ValidationSlack.ValidationSlug)
	require.NoError(t, err)
	require.ErrorIs(t, deliveryWorker.Work(ctx, replaced), authorization.ErrQueuedAuthorityLost)
	require.Equal(t, 2, sends)

	rateLimited := run(0)
	normal := slack.send
	slack.send = func(*http.Request) (*http.Response, error) {
		sends++
		response := alertFixtureResponse(http.StatusTooManyRequests, "rate-limited")
		response.Header.Set("Retry-After", "1")
		return response, nil
	}
	var snoozed *river.JobSnoozeError
	require.ErrorAs(t, deliveryWorker.Work(ctx, rateLimited), &snoozed)
	slack.send = normal
	_, err = db.Exec(ctx, `UPDATE alert_delivery_attempts attempt SET retry_after_at=now()-interval '1 minute'
FROM notification_records record WHERE attempt.notification_record_id=record.id AND record.organization_id=10 AND record.slug=$1`,
		rateLimited.Args.RecordSlug)
	require.NoError(t, err)
	require.NoError(t, deliveryWorker.Work(ctx, rateLimited))
	require.Equal(t, 4, sends, "a definitively rejected request can be retried under current authority")
}
