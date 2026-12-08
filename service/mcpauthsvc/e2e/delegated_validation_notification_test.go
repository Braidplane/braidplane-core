package e2e

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/postgres/notifications"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/notificationsvc"
	"github.com/Braidplane/braidplane-core/service/worker/consumer"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

func checkDelegatedValidationNotification(t *testing.T, db *pgxpool.Pool, writer, path, deploymentArgs string,
	request func(*testing.T, string, string, string, string, int) string, calls []mcpFixtureCall,
	notificationService notificationsvc.Service, slack *queuedSlackTest,
) {
	t.Helper()
	ctx := t.Context()
	const missingRevision = `{
	  "metadata":{"slug":"catalog","name":"Synthetic missing revision"},
	  "steps":[{"kind":"input","slug":"read-orders","input":{
	    "output_contract_ref":{"contract_slug":"fixture-validation-contract","revision_slug":"not-stored",
	      "schema_object_id":"order","representation":"json","root_shape":"object"}}},
	    {"kind":"transform","slug":"shape-orders","transform":{"inputs":{"input":"read-orders"},"sql":"SELECT units FROM input","output_kind":"rows"}}]
	}`
	_, err := db.Exec(ctx, "UPDATE pipeline_specs SET spec_jsonb=$1 WHERE id=71", missingRevision)
	require.NoError(t, err)
	_, err = db.Exec(ctx, `INSERT INTO permissions(resource,action) VALUES ('environments','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions(role_id,permission_id) SELECT 72,id FROM permissions WHERE (resource,action)=('environments','read');
INSERT INTO permissions(resource,action) VALUES ('projects','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions(role_id,permission_id) SELECT 129,id FROM permissions WHERE (resource,action)=('projects','read');
INSERT INTO odcs_contracts(organization_id,project_id,slug,name,odcs_id)
VALUES (10,11,'fixture-validation-contract','Orders','fixture-validation-contract');
WITH destination AS (
    INSERT INTO alert_destinations(organization_id,slug,name,type,non_secret_config)
    VALUES(10,'fixture-validation-alert','Validation fixture','email','{"recipients":["alerts@example.test"]}') RETURNING id
), policy AS (
    INSERT INTO alert_policies(organization_id,slug,name,scope,notification_type)
    VALUES(10,'fixture-validation-alert','Validation fixture','organization','pipeline.contract_failure') RETURNING id
)
INSERT INTO alert_policy_destinations(organization_id,alert_policy_id,destination_id)
SELECT 10,policy.id,destination.id FROM policy,destination`)
	require.NoError(t, err)
	var grantID int64
	var originalScopes []string
	require.NoError(t, db.QueryRow(ctx, `SELECT g.grant_id,g.operation_scope_keys FROM mcp_oauth_credentials c
JOIN mcp_oauth_grants g ON g.grant_id=c.grant_id WHERE c.credential_hash=$1`,
		oauthflow.HashState(writer)).Scan(&grantID, &originalScopes))
	key := authorization.DelegationScopeKey(authorization.SourceDelegatedUser, authorization.OperationPublishValidationNotification)
	require.NotEmpty(t, key)
	require.Contains(t, originalScopes, key)
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(ctx), `UPDATE mcp_oauth_grants SET revoked_at=NULL,
operation_scope_keys=$2 WHERE grant_id=$1`, grantID, originalScopes)
		require.NoError(t, err)
		_, err = db.Exec(context.WithoutCancel(ctx), `DELETE FROM alert_policies WHERE organization_id=10 AND slug='fixture-validation-alert';
DELETE FROM alert_destinations WHERE organization_id=10 AND slug='fixture-validation-alert';
DELETE FROM odcs_contracts WHERE organization_id=10 AND project_id=11 AND slug='fixture-validation-contract';
DELETE FROM role_permissions rp USING permissions p WHERE rp.permission_id=p.id
  AND (rp.role_id,p.resource,p.action) IN ((72,'environments','read'),(129,'projects','read'));`)
		require.NoError(t, err)
	})
	validation := func(raw string) string {
		t.Helper()
		var result api.PipelineValidationResultRecord
		require.NoError(t, json.Unmarshal([]byte(raw), &result))
		require.False(t, result.Valid)
		require.NotEmpty(t, result.ValidationSlug)
		var diagnostics []byte
		require.NoError(t, db.QueryRow(ctx, "SELECT diagnostics FROM pipeline_validation_results WHERE project_id=11 AND validation_slug=$1",
			result.ValidationSlug).Scan(&diagnostics))
		require.Contains(t, string(diagnostics), "ODCS_REFERENCE_UNAVAILABLE")
		return result.ValidationSlug
	}
	slackKey := authorization.DelegationScopeKey(authorization.SourceDelegatedUser, authorization.OperationDeliverValidationSlackNotification)
	emailKey := authorization.DelegationScopeKey(authorization.SourceDelegatedUser, authorization.OperationDeliverValidationEmailNotification)
	require.Contains(t, originalScopes, emailKey)
	slackScopes := slices.DeleteFunc(slices.Clone(originalScopes), func(scope string) bool { return scope == emailKey })
	inAppScopes := slices.DeleteFunc(slices.Clone(slackScopes), func(scope string) bool { return scope == slackKey })
	_, err = db.Exec(ctx, "UPDATE mcp_oauth_grants SET operation_scope_keys=array_remove($2::text[],$3) WHERE grant_id=$1", grantID, inAppScopes, key)
	require.NoError(t, err)
	withoutConsent := validation(request(t, http.MethodPost, path, writer, "", http.StatusOK))
	var count int
	require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM river_job WHERE args#>>'{candidate,SourceRefs,validation_result_slug}'=$1`, withoutConsent).Scan(&count))
	require.Zero(t, count)
	_, err = db.Exec(ctx, "UPDATE mcp_oauth_grants SET operation_scope_keys=$2 WHERE grant_id=$1", grantID, inAppScopes)
	require.NoError(t, err)

	loadJob := func(slug string) *river.Job[jobs.DelegatedNotificationCandidateArgs] {
		t.Helper()
		job := &river.Job[jobs.DelegatedNotificationCandidateArgs]{JobRow: &rivertype.JobRow{}}
		var payload []byte
		require.NoError(t, db.QueryRow(ctx, `SELECT id,args FROM river_job WHERE kind='notification_candidate_delegated' AND queue='notification_candidate_delegated'
    AND args#>>'{candidate,SourceRefs,validation_result_slug}'=$1`, slug).Scan(&job.ID, &payload))
		require.NoError(t, json.Unmarshal(payload, &job.Args))
		require.True(t, job.Args.Delegated)
		require.NotNil(t, job.Args.DelegatedActor)
		require.NotContains(t, string(payload), `"allow_slack"`, "older workers must be able to verify in-app-only jobs")
		legacy := jobs.NotificationCandidateArgs(job.Args)
		require.NotEqual(t, legacy.Kind(), job.Args.Kind())
		require.NotEqual(t, legacy.InsertOpts().Queue, job.Args.InsertOpts().Queue)
		return job
	}
	worker := consumer.NewDelegatedNotificationCandidateWorker(notificationService)
	for _, call := range calls {
		job := loadJob(validation(mcpStructuredResult(t, call(writer, "revalidate_pipeline", deploymentArgs, http.StatusOK))))
		changed := *job
		changed.Args.Delegated, changed.Args.DelegatedActor = false, nil
		require.ErrorIs(t, worker.Work(ctx, &changed), authorization.ErrQueuedDelegationDenied)
		require.NoError(t, worker.Work(ctx, job))
		require.NoError(t, worker.Work(ctx, job))
		targets, err := notifications.New().ListDeliveryTargetsForRecord(ctx, db, "first", job.Args.ObservationSlug)
		require.NoError(t, err)
		require.True(t, slices.ContainsFunc(targets, func(target notifications.DeliveryTarget) bool {
			return target.DestinationSlug == "fixture-validation-alert"
		}), "the independently configured destination is eligible for the in-app alert")
		require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM river_job WHERE kind='notification_delivery' AND args->>'record_slug'=$1`,
			job.Args.ObservationSlug).Scan(&count))
		require.Zero(t, count)
	}
	job := loadJob(validation(request(t, http.MethodPost, path, writer, "", http.StatusOK)))
	_, err = db.Exec(ctx, "UPDATE mcp_oauth_grants SET revoked_at=now() WHERE grant_id=$1", grantID)
	require.NoError(t, err)
	require.ErrorIs(t, worker.Work(ctx, job), authorization.ErrQueuedAuthorityLost)
	_, err = notifications.New().FindRecordBySlug(ctx, db, "first", job.Args.ObservationSlug)
	require.ErrorIs(t, err, notificationsvc.ErrRecordNotFound)
	_, err = db.Exec(ctx, "UPDATE mcp_oauth_grants SET revoked_at=NULL, operation_scope_keys=$2 WHERE grant_id=$1", grantID, slackScopes)
	require.NoError(t, err)
	checkDelegatedValidationSlack(t, db, writer, path, deploymentArgs, request, calls, notificationService, slack, grantID, slackScopes, validation, loadJob)
	t.Run("email pins each recipient and rechecks authorization before SMTP", func(t *testing.T) {
		emailScopes := slices.DeleteFunc(slices.Clone(originalScopes), func(scope string) bool { return scope == slackKey })
		checkDelegatedValidationEmail(t, db, grantID, emailScopes, notificationService, func(t *testing.T, index int) string {
			return validation(mcpStructuredResult(t, calls[index](writer, "revalidate_pipeline", deploymentArgs, http.StatusOK)))
		})
	})
}
