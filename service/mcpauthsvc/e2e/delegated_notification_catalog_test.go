package e2e

import (
	"net/http"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/clock"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/notifications"
	"github.com/Braidplane/braidplane-core/service/notificationsvc"
)

type unavailableNotificationEffects struct {
	notificationsvc.NotificationDeliveryProducer
	notificationsvc.NotificationEmailProducer
	notificationsvc.LifecycleEventProducer
}

func newNotificationCatalog(txm postgres.TransactionManager) notificationsvc.Service {
	effects := unavailableNotificationEffects{}
	return notificationsvc.New(txm, notifications.New(), clock.New(), effects, effects, effects, notificationsvc.ConnectionProviders{}, "")
}

func checkNotificationCatalog(t *testing.T, db *pgxpool.Pool, user, machine, native string, request func(*testing.T, string, string, string, string, int) string) {
	t.Helper()
	const org, foreign = "/organizations/first", "/organizations/second"
	const notifications, policies = "/notifications", "/alert-policies"
	const record, policy = notifications + "/synthetic", policies + "/synthetic"
	exec := func(sql string) {
		t.Helper()
		_, err := db.Exec(t.Context(), sql)
		require.NoError(t, err)
	}
	exec(`
INSERT INTO notification_records (id,organization_id,slug,notification_type,severity,lifecycle_state,dedupe_fingerprint,source_entity_type,source_action,safe_metadata) VALUES
    (111,10,'synthetic','pipeline.run_succeeded','info','open','dedupe-local','pipeline_run','execute','{"summary":"Local notification"}'),
    (112,10,'other','pipeline.run_succeeded','info','open','dedupe-other','pipeline_run','execute','{"summary":"Other local notification"}'),
    (113,20,'synthetic','pipeline.run_succeeded','info','open','dedupe-foreign','pipeline_run','execute','{"summary":"Foreign notification"}');
INSERT INTO alert_policies (id,organization_id,slug,name,scope) VALUES
    (111,10,'synthetic','Local policy','organization'),(112,10,'other','Other local policy','organization'),(113,20,'synthetic','Foreign policy','organization');
INSERT INTO roles (id,organization_id,name,slug) VALUES (111,10,'Notification reader','notification-reader');
INSERT INTO permissions (resource,action) VALUES ('notifications','read'),('alert_policies','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 111,id FROM permissions WHERE (resource,action) IN (('notifications','read'),('alert_policies','read'));
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,111,'resource','notifications',111),(10,NULL,15,111,'resource','notifications',111),
       (10,19,NULL,111,'resource','alert_policies',111),(10,NULL,15,111,'resource','alert_policies',111);
`)
	for _, token := range []string{user, machine, native} {
		require.Contains(t, request(t, http.MethodGet, org+record, token, "", http.StatusOK), "Local notification")
		require.Contains(t, request(t, http.MethodGet, org+policy, token, "", http.StatusOK), "Local policy")
		for _, path := range []string{notifications, policies, notifications + "/other", policies + "/other"} {
			request(t, http.MethodGet, org+path, token, "", http.StatusForbidden)
		}
	}
	exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,111,'organization','organizations',10),(10,NULL,15,111,'organization','organizations',10);
`)
	for _, token := range []string{user, machine, native} {
		listed := request(t, http.MethodGet, org+notifications, token, "", http.StatusOK)
		require.Contains(t, listed, "Other local notification")
		require.NotContains(t, listed, "Foreign notification")
		listed = request(t, http.MethodGet, org+policies, token, "", http.StatusOK)
		require.Contains(t, listed, "Other local policy")
		require.NotContains(t, listed, "Foreign policy")
	}
	for _, token := range []string{user, machine} {
		request(t, http.MethodGet, foreign+record, token, "", http.StatusUnauthorized)
		request(t, http.MethodGet, foreign+policy, token, "", http.StatusUnauthorized)
		request(t, http.MethodPost, org+record+"/acknowledge", token, `{}`, http.StatusForbidden)
		request(t, http.MethodGet, org+record+"/delivery-attempts", token, "", http.StatusForbidden)
	}
	exec(`DELETE FROM authorization_scoped_grants WHERE role_id=111`)
}
