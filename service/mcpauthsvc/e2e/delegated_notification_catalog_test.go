package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/clock"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/queue"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/notifications"
	"github.com/Braidplane/braidplane-core/service/eventssvc"
	"github.com/Braidplane/braidplane-core/service/notificationsvc"
)

type unavailableNotificationEffects struct {
	notificationsvc.NotificationDeliveryProducer
	notificationsvc.NotificationEmailProducer
}

// River does not promise insertion result order.
type reversedNotificationQueue struct{ queue.BatchEnqueuer }

func (q reversedNotificationQueue) EnqueueBatchTx(ctx context.Context, tx postgres.DBTX, account slug.Slug, requests []queue.EnqueueRequest) ([]queue.QueuedJob, error) {
	jobs, err := q.BatchEnqueuer.EnqueueBatchTx(ctx, tx, account, requests)
	slices.Reverse(jobs)
	return jobs, err
}

func newNotificationCatalog(txm postgres.TransactionManager, enqueuer queue.Enqueuer, slack notificationsvc.ConnectionProvider,
	audit notificationsvc.LifecycleEventProducer, deliveries notificationsvc.NotificationDeliveryProducer,
) notificationsvc.Service {
	return notificationsvc.New(txm, notifications.New(), clock.New(), deliveries, unavailableNotificationEffects{}, audit,
		notificationsvc.ConnectionProviders{model.AlertDestinationTypeSlack: slack}, "", notificationsvc.WithDelegatedAlertTestQueue(enqueuer))
}

func checkNotificationCatalog(t *testing.T, db *pgxpool.Pool, events eventssvc.Service, user, writer, machine, native string, request func(*testing.T, string, string, string, string, int) string, newCall, newLegacyCall func(*testing.T) mcpFixtureCall) {
	t.Helper()
	call := newCall(t)
	const org, foreign = "/organizations/first", "/organizations/second"
	const notifications, policies = "/notifications", "/alert-policies"
	const record, policy = notifications + "/synthetic", policies + "/synthetic"
	const deliveries = record + "/delivery-attempts"
	const batch = "/alert-delivery-attempts?notification_slugs=synthetic"
	const destinations, connections = "/alert-destinations", "/notification-connections"
	const destination = destinations + "/synthetic-email"
	const sourceCatalog = "/alert-policy-source-metadata"
	const sourceReferences = sourceCatalog + "?source_kind=project&source_action=create"
	const noticeArgs = `{"path":{"notification_slug":"synthetic"}}`
	const otherArgs = `{"path":{"notification_slug":"other"}}`
	const batchArgs = `{"query":{"notification_slugs":["synthetic"],"limit_per_notification":1}}`
	const policyArgs = `{"path":{"alert_policy_slug":"synthetic"}}`
	const otherPolicyArgs = `{"path":{"alert_policy_slug":"other"}}`
	const destinationArgs = `{"path":{"alert_destination_slug":"synthetic-email"}}`
	const otherDestinationArgs = `{"path":{"alert_destination_slug":"synthetic-slack"}}`
	const refsArgs = `{"query":{"source_kind":"project","source_action":"create"}}`
	parity := func(token, name, args, rest string) {
		t.Helper()
		if token != native {
			require.JSONEq(t, rest, mcpStructuredResult(t, call(token, name, args, http.StatusOK)))
		}
	}
	denied := func(token, name, args string) {
		t.Helper()
		if token != native {
			require.Contains(t, call(token, name, args, http.StatusOK), "AUTH_FORBIDDEN")
		}
	}
	exec := func(t *testing.T, sql string) {
		t.Helper()
		_, err := db.Exec(t.Context(), sql)
		require.NoError(t, err)
	}
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM authorization_scoped_grants WHERE role_id IN (111,118,130,19001,19002)`)
		require.NoError(t, err)
	})
	exec(t, `
INSERT INTO notification_records (id,organization_id,slug,notification_type,severity,lifecycle_state,dedupe_fingerprint,source_entity_type,source_action,safe_metadata) VALUES
    (111,10,'synthetic','pipeline.run_succeeded','info','open','dedupe-local','pipeline_run','execute','{"summary":"Local notification"}'),
    (112,10,'other','pipeline.run_succeeded','info','open','dedupe-other','pipeline_run','execute','{"summary":"Other local notification"}'),
    (113,20,'synthetic','pipeline.run_succeeded','info','open','dedupe-foreign','pipeline_run','execute','{"summary":"Foreign notification"}');
INSERT INTO alert_policies (id,organization_id,slug,name,scope) VALUES
    (111,10,'synthetic','Local policy','organization'),(112,10,'other','Other local policy','organization'),(113,20,'synthetic','Foreign policy','organization');
INSERT INTO alert_destinations (id,organization_id,slug,name,type,non_secret_config) VALUES
    (111,10,'synthetic-email','Local email destination','email','{"recipients":["ops@example.test"],"legacy":"legacy-destination-material"}'),
    (112,10,'synthetic-slack','Local Slack destination','slack','{"connection_slug":"synthetic-slack","legacy":"legacy-destination-material"}'),
    (113,20,'synthetic-email','Foreign email destination','email','{"recipients":["foreign@example.test"]}');
INSERT INTO alert_policy_destinations (organization_id,alert_policy_id,destination_id) VALUES (10,111,111);
INSERT INTO credentials (id,organization_id,slug,kind,status) VALUES
    (140,10,'notification-slack','oauth2_grant','active'),(141,20,'notification-slack','oauth2_grant','active');
INSERT INTO credential_oauth_grants (credential_id,provider,encrypted_token_set,account) VALUES
    (140,'slack','synthetic-encrypted-token'::bytea,'{"id":"local-workspace","name":"Local workspace","channel_id":"local-channel","channel_name":"Local channel","token":"synthetic-legacy-token"}'),
    (141,'slack','synthetic-encrypted-token'::bytea,'{"id":"foreign-workspace","name":"Foreign workspace"}');
INSERT INTO notification_connections (organization_id,slug,name,provider,credential_id) VALUES
    (10,'synthetic-slack','Local Slack connection','slack',140),(20,'synthetic-slack','Foreign Slack connection','slack',141);
INSERT INTO alert_delivery_attempts (id,organization_id,slug,notification_record_id,alert_policy_id,destination_type,status,
    job_kind,job_queue,job_state,queued_at,provider_response_metadata,error_message) VALUES
    (111,10,'local-attempt',111,111,'email','failed','synthetic','synthetic','discarded',now(),'{"detail":"synthetic-provider-metadata"}','synthetic-provider-error'),
    (112,10,'other-attempt',112,112,'email','sent','synthetic','synthetic','completed',now(),'{}',NULL),
    (113,20,'foreign-attempt',113,113,'email','sent','synthetic','synthetic','completed',now(),'{}',NULL);
INSERT INTO roles (id,organization_id,name,slug) VALUES (111,10,'Notification reader','notification-reader');
INSERT INTO permissions (resource,action) VALUES ('notifications','read'),('alert_policies','read'),('alert_destinations','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 111,id FROM permissions
    WHERE (resource,action) IN (('notifications','read'),('alert_policies','read'),('alert_destinations','read'));
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,111,'resource','notifications',111),(10,NULL,15,111,'resource','notifications',111),
       (10,19,NULL,111,'resource','alert_policies',111),(10,NULL,15,111,'resource','alert_policies',111),
       (10,19,NULL,111,'resource','alert_destinations',111),(10,NULL,15,111,'resource','alert_destinations',111);
`)
	for _, entry := range []struct{ org, project slug.Slug }{{"first", "local-event-project"}, {"second", "foreign-event-project"}} {
		_, err := events.CreateEvent(t.Context(), eventssvc.CreateEventParams{
			OrgSlug: entry.org, Slug: entry.project, ActorType: model.EventActorTypeSystem, EntityType: model.EventEntityTypeProject,
			EntitySlug: &entry.project, Action: model.EventActionCreate, OccurredAt: time.Now().UTC(),
			Metadata: map[string]any{"project_slug": entry.project.String(), "source_ref": entry.project.String()},
		})
		require.NoError(t, err)
	}
	for _, token := range []string{user, machine, native} {
		notice := request(t, http.MethodGet, org+record, token, "", http.StatusOK)
		require.Contains(t, notice, "Local notification")
		parity(token, "get_notification", noticeArgs, notice)
		denied(token, "get_notification", otherArgs)
		denied(token, "list_notifications", "{}")
		policyDetail := request(t, http.MethodGet, org+policy, token, "", http.StatusOK)
		require.Contains(t, policyDetail, "Local policy")
		require.Contains(t, policyDetail, `"destination_slugs":["synthetic-email"]`)
		parity(token, "get_alert_policy", policyArgs, policyDetail)
		denied(token, "get_alert_policy", otherPolicyArgs)
		denied(token, "list_alert_policies", "{}")
		for _, path := range []string{notifications, policies, notifications + "/other", policies + "/other"} {
			request(t, http.MethodGet, org+path, token, "", http.StatusForbidden)
		}
		attempts := request(t, http.MethodGet, org+deliveries, token, "", http.StatusOK)
		require.Contains(t, attempts, "local-attempt")
		require.NotContains(t, attempts, "other-attempt")
		parity(token, "list_notification_delivery_attempts", noticeArgs, attempts)
		denied(token, "list_notification_delivery_attempts", otherArgs)
		denied(token, "list_alert_delivery_attempts", batchArgs)
		if token == native {
			require.Contains(t, attempts, "synthetic-provider-error")
		} else {
			require.NotContains(t, attempts, "synthetic-provider-")
			require.Contains(t, attempts, `"alert_policy_slug":null`)
		}
		request(t, http.MethodGet, org+notifications+"/other/delivery-attempts", token, "", http.StatusForbidden)
		request(t, http.MethodGet, org+batch, token, "", http.StatusForbidden)
		destinationDetail := request(t, http.MethodGet, org+destination, token, "", http.StatusOK)
		require.Contains(t, destinationDetail, "ops@example.test")
		parity(token, "get_alert_destination", destinationArgs, destinationDetail)
		denied(token, "get_alert_destination", otherDestinationArgs)
		denied(token, "list_alert_destinations", "{}")
		denied(token, "list_notification_connections", "{}")
		denied(token, "list_alert_policy_source_metadata", "{}")
		if token == native {
			require.Contains(t, destinationDetail, "legacy-destination-material")
		} else {
			require.NotContains(t, destinationDetail, "legacy-destination-material")
		}
		request(t, http.MethodGet, org+destinations+"/synthetic-slack", token, "", http.StatusForbidden)
		request(t, http.MethodGet, org+destinations, token, "", http.StatusForbidden)
		request(t, http.MethodGet, org+connections, token, "", http.StatusForbidden)
		request(t, http.MethodGet, org+sourceCatalog, token, "", http.StatusForbidden)
	}
	exec(t, `
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,111,'organization','organizations',10),(10,NULL,15,111,'organization','organizations',10);
`)
	for _, token := range []string{user, machine, native} {
		listed := request(t, http.MethodGet, org+notifications, token, "", http.StatusOK)
		require.Contains(t, listed, "Other local notification")
		require.NotContains(t, listed, "Foreign notification")
		parity(token, "list_notifications", "{}", listed)
		paged := request(t, http.MethodGet, org+notifications+"?limit=1", token, "", http.StatusOK)
		parity(token, "list_notifications", `{"query":{"limit":1.0}}`, paged)
		listed = request(t, http.MethodGet, org+policies, token, "", http.StatusOK)
		require.Contains(t, listed, "Other local policy")
		require.NotContains(t, listed, "Foreign policy")
		require.Contains(t, listed, `"destination_slugs":[]`)
		parity(token, "list_alert_policies", "{}", listed)
		parity(token, "list_alert_policies", `{"query":{"limit":1.0}}`, request(t, http.MethodGet, org+policies+"?limit=1", token, "", http.StatusOK))
		attempts := request(t, http.MethodGet, org+batch+"&limit_per_notification=1", token, "", http.StatusOK)
		require.Contains(t, attempts, `"has_more":false`)
		require.NotContains(t, attempts, `"next_cursor"`)
		require.NotContains(t, attempts, `"prev_cursor"`)
		require.Contains(t, attempts, "local-attempt")
		require.NotContains(t, attempts, "other-attempt")
		require.NotContains(t, attempts, "foreign-attempt")
		parity(token, "list_alert_delivery_attempts", strings.Replace(batchArgs, `"limit_per_notification":1`, `"limit_per_notification":1.0`, 1), attempts)
		if token != native {
			require.NotContains(t, attempts, "synthetic-provider-")
		}
		destinationsList := request(t, http.MethodGet, org+destinations, token, "", http.StatusOK)
		require.Contains(t, destinationsList, `"connection_slug":"synthetic-slack"`)
		require.NotContains(t, destinationsList, "Foreign email destination")
		parity(token, "list_alert_destinations", "{}", destinationsList)
		parity(token, "list_alert_destinations", `{"query":{"limit":1e0}}`, request(t, http.MethodGet, org+destinations+"?limit=1", token, "", http.StatusOK))
		if token != native {
			require.NotContains(t, destinationsList, "legacy-destination-material")
		}
		connectionsList := request(t, http.MethodGet, org+connections, token, "", http.StatusOK)
		require.Contains(t, connectionsList, "local-workspace")
		require.NotContains(t, connectionsList, "foreign-workspace")
		require.NotContains(t, connectionsList, "synthetic-encrypted-token")
		require.NotContains(t, connectionsList, "synthetic-legacy-token")
		parity(token, "list_notification_connections", "{}", `{"connections":`+connectionsList+`}`)
		sources := request(t, http.MethodGet, org+sourceCatalog, token, "", http.StatusOK)
		require.Contains(t, sources, `"source_refs":[]`)
		parity(token, "list_alert_policy_source_metadata", "{}", sources)
	}
	t.Run("bulk delivery diagnostics report how to split oversized results", func(t *testing.T) {
		call := newCall(t)
		exec(t, `
INSERT INTO notification_records (id,organization_id,slug,notification_type,severity,lifecycle_state,dedupe_fingerprint,source_entity_type,source_action,safe_metadata)
SELECT 13000+n,10,'mcp-batch-'||n,'pipeline.run_succeeded','info','open','mcp-batch-'||n,'pipeline_run','execute','{}'
FROM generate_series(1,50) n;
INSERT INTO alert_delivery_attempts (id,organization_id,slug,notification_record_id,alert_policy_id,destination_type,status,
    job_kind,job_queue,job_state,queued_at,provider_response_metadata)
SELECT 14000+n*10+a,10,'mcp-batch-attempt-'||n||'-'||a,13000+n,111,'email','sent','synthetic','synthetic','completed',now(),'{}'
FROM generate_series(1,50) n CROSS JOIN generate_series(1,10) a;`)
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM alert_delivery_attempts WHERE organization_id=10 AND slug LIKE 'mcp-batch-attempt-%';
DELETE FROM notification_records WHERE organization_id=10 AND slug LIKE 'mcp-batch-%';`)
			require.NoError(t, err)
		})
		slugs := make([]string, 50)
		for i := range slugs {
			slugs[i] = fmt.Sprintf("mcp-batch-%d", i+1)
		}
		encoded, err := json.Marshal(slugs)
		require.NoError(t, err)
		args := fmt.Sprintf(`{"query":{"notification_slugs":%s,"limit_per_notification":10}}`, encoded)
		for _, token := range []string{user, machine} {
			result := call(token, "list_alert_delivery_attempts", args, http.StatusOK)
			require.Contains(t, result, "MCP_RESULT_TOO_LARGE")
			require.Contains(t, result, "lower limit_per_notification")
			smaller := strings.Replace(args, `"limit_per_notification":10`, `"limit_per_notification":1`, 1)
			require.Contains(t, mcpStructuredResult(t, call(token, "list_alert_delivery_attempts", smaller, http.StatusOK)), "mcp-batch-attempt-50")
		}
	})
	for _, token := range []string{user, machine} {
		request(t, http.MethodGet, foreign+record, token, "", http.StatusUnauthorized)
		request(t, http.MethodGet, foreign+policy, token, "", http.StatusUnauthorized)
		request(t, http.MethodPost, org+record+"/acknowledge", token, `{}`, http.StatusForbidden)
		denied(token, "acknowledge_notification", noticeArgs)
		request(t, http.MethodGet, foreign+deliveries, token, "", http.StatusUnauthorized)
		request(t, http.MethodGet, foreign+batch, token, "", http.StatusUnauthorized)
		request(t, http.MethodGet, foreign+destination, token, "", http.StatusUnauthorized)
		request(t, http.MethodGet, foreign+connections, token, "", http.StatusUnauthorized)
		request(t, http.MethodPost, org+connections, token, "{}", http.StatusForbidden)
		request(t, http.MethodGet, org+sourceReferences, token, "", http.StatusForbidden)
		denied(token, "list_alert_policy_source_metadata", refsArgs)
		request(t, http.MethodGet, foreign+sourceCatalog, token, "", http.StatusUnauthorized)
	}
	require.Contains(t, request(t, http.MethodGet, org+sourceReferences, native, "", http.StatusOK), "local-event-project")
	exec(t, `
INSERT INTO roles (id,organization_id,name,slug) VALUES (130,10,'Alert event reader','alert-event-reader');
INSERT INTO permissions (resource,action) VALUES ('events','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 130,id FROM permissions WHERE (resource,action)=('events','read');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,130,'organization','organizations',10),(10,NULL,15,130,'organization','organizations',10);
`)
	for _, token := range []string{user, machine} {
		refs := request(t, http.MethodGet, org+sourceReferences, token, "", http.StatusOK)
		require.Contains(t, refs, "local-event-project")
		require.NotContains(t, refs, "foreign-event-project")
		parity(token, "list_alert_policy_source_metadata", refsArgs, refs)
		activity := request(t, http.MethodGet, org+"/events", token, "", http.StatusOK)
		require.Contains(t, activity, "local-event-project")
		require.NotContains(t, activity, "foreign-event-project")
	}
	exec(t, `
INSERT INTO roles (id,organization_id,name,slug) VALUES (118,10,'Notification updater','notification-updater');
INSERT INTO permissions (resource,action) VALUES ('notifications','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 118,id FROM permissions WHERE (resource,action)=('notifications','update');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,118,'resource','notifications',111),(10,NULL,15,118,'resource','notifications',111);
`)
	for _, token := range []string{writer, machine} {
		denied(token, "acknowledge_notification", otherArgs)
		denied(token, "resolve_notification", otherArgs)
		request(t, http.MethodPost, org+notifications+"/other/resolve", token, "", http.StatusForbidden)
		request(t, http.MethodPost, foreign+record+"/resolve", token, "", http.StatusUnauthorized)
	}
	request(t, http.MethodPost, org+record+"/resolve", user, "", http.StatusForbidden)
	denied(user, "acknowledge_notification", noticeArgs)
	denied(user, "resolve_notification", noticeArgs)
	acknowledged := mcpStructuredResult(t, call(writer, "acknowledge_notification", noticeArgs, http.StatusOK))
	require.Contains(t, acknowledged, `"lifecycle_state":"acknowledged"`)
	require.JSONEq(t, request(t, http.MethodGet, org+record, writer, "", http.StatusOK), acknowledged)
	resolved := mcpStructuredResult(t, call(machine, "resolve_notification", noticeArgs, http.StatusOK))
	require.Contains(t, resolved, `"lifecycle_state":"resolved"`)
	require.JSONEq(t, request(t, http.MethodGet, org+record, machine, "", http.StatusOK), resolved)
	t.Run("deletion requires exact alert policy or destination authority", func(t *testing.T) {
		modern, legacy := newCall(t), newLegacyCall(t)
		exec(t, `
INSERT INTO alert_policies (id,organization_id,slug,name,scope) VALUES
    (19001,10,'mcp-delete-user','User policy','organization'),(19002,10,'mcp-delete-machine','Machine policy','organization');
INSERT INTO alert_destinations (id,organization_id,slug,name,type,non_secret_config) VALUES
    (19001,10,'mcp-delete-user','User destination','email','{"recipients":["user@example.test"]}'),
    (19002,10,'mcp-delete-machine','Machine destination','email','{"recipients":["machine@example.test"]}');
INSERT INTO alert_policy_destinations (organization_id,alert_policy_id,destination_id) VALUES
    (10,19001,19001),(10,19002,19002),(10,111,19001),(10,19002,111);
INSERT INTO alert_delivery_attempts (id,organization_id,slug,notification_record_id,alert_policy_id,destination_type,status,
    job_kind,job_queue,job_state,queued_at,provider_response_metadata) VALUES
    (19001,10,'mcp-delete-retained',111,19001,'email','sent','synthetic','synthetic','completed',now(),'{}');
INSERT INTO roles (id,organization_id,name,slug) VALUES (19001,10,'Scoped alert deletion','scoped-alert-deletion');
INSERT INTO permissions (resource,action) VALUES ('alert_policies','delete'),('alert_destinations','delete') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 19001,id FROM permissions
    WHERE (resource,action) IN (('alert_policies','delete'),('alert_destinations','delete'));
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id) VALUES
    (10,19,NULL,19001,'resource','alert_policies',19001),(10,19,NULL,19001,'resource','alert_destinations',19001),
    (10,NULL,15,19001,'resource','alert_policies',19002),(10,NULL,15,19001,'resource','alert_destinations',19002);
`)
		for _, tc := range []struct{ tool, param, route string }{
			{"delete_alert_policy", "alert_policy_slug", policies},
			{"delete_alert_destination", "alert_destination_slug", destinations},
		} {
			userArgs := fmt.Sprintf(`{"path":{%q:"mcp-delete-user"}}`, tc.param)
			machineArgs := fmt.Sprintf(`{"path":{%q:"mcp-delete-machine"}}`, tc.param)
			require.Contains(t, modern(user, tc.tool, userArgs, http.StatusOK), "AUTH_FORBIDDEN")
			require.Contains(t, modern(writer, tc.tool, machineArgs, http.StatusOK), "AUTH_FORBIDDEN")
			require.Contains(t, legacy(machine, tc.tool, userArgs, http.StatusOK), "AUTH_FORBIDDEN")
			request(t, http.MethodDelete, org+tc.route+"/mcp-delete-machine", writer, "", http.StatusForbidden)
			request(t, http.MethodDelete, foreign+tc.route+"/mcp-delete-user", writer, "", http.StatusUnauthorized)
			require.JSONEq(t, `{}`, mcpStructuredResult(t, modern(writer, tc.tool, userArgs, http.StatusOK)))
			require.JSONEq(t, `{}`, mcpStructuredResult(t, legacy(machine, tc.tool, machineArgs, http.StatusOK)))
		}
		var remainingPolicies, remainingDestinations, remainingBindings, retainedAttempts int
		require.NoError(t, db.QueryRow(t.Context(), `SELECT
    (SELECT count(*) FROM alert_policies WHERE id IN (19001,19002)),
    (SELECT count(*) FROM alert_destinations WHERE id IN (19001,19002)),
    (SELECT count(*) FROM alert_policy_destinations WHERE alert_policy_id IN (19001,19002) OR destination_id IN (19001,19002)),
    (SELECT count(*) FROM alert_delivery_attempts WHERE id=19001 AND alert_policy_id IS NULL AND notification_record_id=111)`).
			Scan(&remainingPolicies, &remainingDestinations, &remainingBindings, &retainedAttempts))
		require.Zero(t, remainingPolicies)
		require.Zero(t, remainingDestinations)
		require.Zero(t, remainingBindings)
		require.Equal(t, 1, retainedAttempts)
	})
	t.Run("alert policy writes authorize the exact parent and each destination", func(t *testing.T) {
		modern, legacy := newCall(t), newLegacyCall(t)
		exec(t, `
DELETE FROM authorization_scoped_grants WHERE role_id=111 AND scope='organization';
INSERT INTO roles (id,organization_id,name,slug) VALUES (19002,10,'Scoped alert policy editor','scoped-alert-policy-editor');
INSERT INTO permissions (resource,action) VALUES ('alert_policies','create'),('alert_policies','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 19002,id FROM permissions
 WHERE resource='alert_policies' AND action IN ('create','update');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id) VALUES
    (10,19,NULL,19002,'resource','projects',11),(10,NULL,15,19002,'resource','projects',11);
`)
		createBody := func(key, project, destination string) string {
			return fmt.Sprintf(`{"slug":%q,"name":"Scoped alert","scope":"project","project_slug":%q,"severity":"critical","destination_slugs":[%q]}`, key, project, destination)
		}
		updateBody := func(project, destination string) string {
			return fmt.Sprintf(`{"name":"Updated scoped alert","scope":"project","project_slug":%q,"severity":"critical","destination_slugs":[%q],"enabled":true}`, project, destination)
		}
		wrapCreate := func(body string) string { return `{"body":` + body + `}` }
		wrapUpdate := func(key, body string) string {
			return fmt.Sprintf(`{"path":{"alert_policy_slug":%q},"body":%s}`, key, body)
		}
		const createTool, updateTool = "create_alert_policy", "update_alert_policy"
		const userSlug, machineSlug = "mcp-write-user", "mcp-write-machine"
		userBody := createBody(userSlug, "visible", "synthetic-email")
		require.Contains(t, modern(user, createTool, wrapCreate(userBody), http.StatusOK), "AUTH_FORBIDDEN")
		require.Contains(t, modern(writer, createTool, wrapCreate(createBody(userSlug, "hidden", "synthetic-email")), http.StatusOK), "AUTH_FORBIDDEN")
		deniedDestination := createBody(userSlug, "visible", "synthetic-slack")
		require.Contains(t, modern(writer, createTool, wrapCreate(deniedDestination), http.StatusOK), "AUTH_FORBIDDEN")
		request(t, http.MethodPost, org+policies, writer, deniedDestination, http.StatusForbidden)
		request(t, http.MethodPost, foreign+policies, writer, userBody, http.StatusUnauthorized)
		require.Contains(t, mcpStructuredResult(t, modern(writer, createTool, wrapCreate(userBody), http.StatusOK)), `"slug":"mcp-write-user"`)
		require.Contains(t, mcpStructuredResult(t, legacy(machine, createTool, wrapCreate(createBody(machineSlug, "visible", "synthetic-email")), http.StatusOK)), `"slug":"mcp-write-machine"`)

		exec(t, `
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10, CASE WHEN slug='mcp-write-user' THEN 19 END, CASE WHEN slug='mcp-write-machine' THEN 15 END,
 19002,'resource','alert_policies',id FROM alert_policies WHERE organization_id=10 AND slug IN ('mcp-write-user','mcp-write-machine');`)
		move := updateBody("hidden", "synthetic-email")
		require.Contains(t, modern(writer, updateTool, wrapUpdate(userSlug, move), http.StatusOK), "AUTH_FORBIDDEN")
		require.Contains(t, legacy(machine, updateTool, wrapUpdate(machineSlug, move), http.StatusOK), "AUTH_FORBIDDEN")
		request(t, http.MethodPut, org+policies+"/"+userSlug, writer, move, http.StatusForbidden)
		require.Contains(t, modern(writer, updateTool, wrapUpdate(userSlug, updateBody("visible", "synthetic-slack")), http.StatusOK), "AUTH_FORBIDDEN")
		require.Contains(t, mcpStructuredResult(t, modern(writer, updateTool, wrapUpdate(userSlug, updateBody("visible", "synthetic-email")), http.StatusOK)), `"project_slug":"visible"`)
		exec(t, `INSERT INTO authorization_scoped_grants (organization_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,15,19002,'resource','projects',12);`)
		require.Contains(t, mcpStructuredResult(t, legacy(machine, updateTool, wrapUpdate(machineSlug, move), http.StatusOK)), `"project_slug":"hidden"`)
		var written int
		require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM alert_policies p
JOIN alert_policy_destinations b ON b.alert_policy_id=p.id AND b.organization_id=p.organization_id
WHERE p.organization_id=10 AND p.name='Updated scoped alert' AND b.destination_id=111
AND ((p.slug='mcp-write-user' AND p.project_id=11) OR (p.slug='mcp-write-machine' AND p.project_id=12))`).Scan(&written))
		require.Equal(t, 2, written)
	})
}
