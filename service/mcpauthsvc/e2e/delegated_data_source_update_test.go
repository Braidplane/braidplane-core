package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/projects"
	"github.com/Braidplane/braidplane-core/service/eventrecorder"
	"github.com/Braidplane/braidplane-core/service/worker/producer"
)

type dataSourceUpdateAudit struct {
	producer.EventProducer
	unavailable bool
}

func (a *dataSourceUpdateAudit) EnqueueRequired(ctx context.Context, tx postgres.DBTX, org slug.Slug, actor model.EventActor, event eventrecorder.Event) (producer.EventRecordJob, error) {
	if a.unavailable {
		record, err := event.EventRecord()
		if err != nil {
			return producer.EventRecordJob{}, err
		}
		if (record.EntitySlug == "update-connection" || record.EntitySlug == "update-snowflake") && record.Action == model.EventActionUpdate {
			return producer.EventRecordJob{}, xerror.Unexpected().Detail("synthetic data source audit outage")
		}
	}
	return a.EventProducer.EnqueueRequired(ctx, tx, org, actor, event)
}

func checkDataSourceUpdate(t *testing.T, db *pgxpool.Pool, audit *dataSourceUpdateAudit, reader, writer, machine string,
	request func(*testing.T, string, string, string, string, int) string, call, legacy mcpFixtureCall,
) {
	t.Helper()
	const path = "/organizations/first/data-sources/update-connection"
	const tool = "update_data_source"
	const rename = `{"name":"Renamed through MCP"}`
	const readOnly = `{"read_only":true}`
	const deactivate = `{"is_active":false}`
	const activate = `{"is_active":true}`
	const snowflakePath = "/organizations/first/data-sources/update-snowflake"
	const snowflakeTimeout = `{"connection_timeout_seconds":15}`
	args := func(source, body string) string {
		return fmt.Sprintf(`{"path":{"ds_slug":%q},"body":%s}`, source, body)
	}
	exec := func(statement string) {
		t.Helper()
		_, err := db.Exec(t.Context(), statement)
		require.NoError(t, err)
	}
	exec(`
INSERT INTO credentials (id,organization_id,slug,kind,status,credential_type,encrypted_payload) VALUES
 (3961,10,'update-connection-key','static_secret','active','postgres','synthetic-unresolvable-connection-key'::bytea),
 (3962,20,'update-connection-key','static_secret','active','postgres','synthetic-foreign-key'::bytea),
 (3963,10,'update-git-key','static_secret','active','git','synthetic-unresolvable-git-key'::bytea),
 (3964,10,'update-snowflake-key','static_secret','active','snowflake','synthetic-unresolvable-snowflake-key'::bytea);
INSERT INTO data_sources (id,organization_id,credential_id,slug,name,type,config,is_active,read_only,last_tested_at,test_error,connection_test_revision) VALUES
 (3961,10,3961,'update-connection','Original local','postgres','{"host":"update.example.test","port":5432,"database":"fixture","ssl_mode":"verify-full","password":"synthetic-private-config"}',true,false,'2026-01-02T03:04:05Z','synthetic-private-diagnostic',9),
 (3962,20,3962,'update-connection','Original foreign','postgres','{}',false,false,NULL,NULL,1),
 (3963,10,3961,'update-sibling','Original sibling','postgres','{}',false,false,NULL,NULL,1),
 (3964,10,3963,'update-git','Original Git','git','{"repo_url":"https://git.example.test/fixture"}',true,false,NULL,NULL,1),
 (3965,10,3964,'update-snowflake','Synthetic Snowflake','snowflake','{"account":"xy12345","warehouse":"FIXTURE_WH","database":"FIXTURE_DB","schema":"PUBLIC","role":"FIXTURE_ROLE"}',true,false,'2026-01-02T03:04:05Z',NULL,7);
INSERT INTO snowflake_wif_bindings(organization_id,data_source_id,issuer,account,state,verified_at)
 VALUES(10,3965,'https://identity.example.test','xy12345','ready',now());
INSERT INTO roles (id,organization_id,name,slug) VALUES
 (3961,10,'Update exact source','update-exact-source'),(3962,10,'Read exact source','read-exact-source');
INSERT INTO permissions (resource,action) VALUES ('datasources','read'),('datasources','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 3961,id FROM permissions WHERE (resource,action)=('datasources','update')
 UNION ALL SELECT 3962,id FROM permissions WHERE (resource,action)=('datasources','read');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id) VALUES
 (10,19,NULL,3961,'resource','datasources',3961),(10,NULL,15,3961,'resource','datasources',3961),
 (10,19,NULL,3961,'resource','datasources',3964),(10,NULL,15,3961,'resource','datasources',3964),
 (10,19,NULL,3961,'resource','datasources',3965),(10,NULL,15,3961,'resource','datasources',3965);
INSERT INTO projects (organization_id,slug,name) VALUES (10,'readonly-backend-fixture','Read-only fixture');`)
	t.Cleanup(func() {
		audit.unavailable = false
		_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM authorization_scoped_grants WHERE role_id IN (3961,3962);
DELETE FROM roles WHERE id IN (3961,3962);
DELETE FROM projects WHERE organization_id=10 AND slug='readonly-backend-fixture';
DELETE FROM snowflake_wif_bindings WHERE organization_id=10 AND data_source_id=3965;
DELETE FROM data_sources WHERE id BETWEEN 3961 AND 3967;
DELETE FROM credentials WHERE id BETWEEN 3961 AND 3965;`)
		require.NoError(t, err)
	})
	request(t, http.MethodPatch, path, writer, rename, http.StatusForbidden)
	requireMCPErrorCode(t, call(writer, tool, args("update-connection", rename), http.StatusOK), "AUTH_FORBIDDEN")
	exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id) VALUES
 (10,19,NULL,3962,'resource','datasources',3961),(10,NULL,15,3962,'resource','datasources',3961),
 (10,19,NULL,3962,'resource','datasources',3964),(10,NULL,15,3962,'resource','datasources',3964),
 (10,19,NULL,3962,'resource','datasources',3965),(10,NULL,15,3962,'resource','datasources',3965);`)
	request(t, http.MethodPatch, path, reader, rename, http.StatusForbidden)
	requireMCPErrorCode(t, call(reader, tool, args("update-connection", rename), http.StatusOK), "AUTH_FORBIDDEN")
	requireMCPErrorCode(t, call(writer, tool, args("update-sibling", rename), http.StatusOK), "AUTH_FORBIDDEN")
	request(t, http.MethodPatch, strings.Replace(path, "/first/", "/second/", 1), writer, rename, http.StatusUnauthorized)
	gitPath := strings.Replace(path, "update-connection", "update-git", 1)
	require.Contains(t, request(t, http.MethodGet, gitPath, writer, "", http.StatusOK), "Original Git")
	projectRepo := projects.NewRepository()
	backend := projects.SetPipelineBackendParams{
		OrgSlug: "first", Slug: "readonly-backend-fixture", PipelineBackendDataSourceSlug: "update-git",
		PipelineBackendRepo: "https://git.example.test/fixture", PipelineBackendTrackedBranch: "main", PipelineBackendPipelineDir: "pipelines",
	}
	require.NoError(t, projectRepo.SetPipelineBackend(t.Context(), db, &backend))
	require.Contains(t, request(t, http.MethodPatch, gitPath, writer, readOnly, http.StatusBadRequest), "DATA_SOURCE_INVALID_INPUT")
	requireMCPErrorCode(t, call(writer, tool, args("update-git", readOnly), http.StatusOK), "VALIDATION_FAILED")
	require.NoError(t, projectRepo.ClearPipelineBackend(t.Context(), db, backend.OrgSlug, backend.Slug))
	t.Run("a waiting attachment rechecks source writability", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		update, err := db.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = update.Rollback(ctx) }()
		_, err = update.Exec(ctx, "UPDATE data_sources SET read_only=true WHERE id=3964")
		require.NoError(t, err)
		attacher, err := db.Acquire(ctx)
		require.NoError(t, err)
		pid := attacher.Conn().PgConn().PID()
		done := make(chan error, 1)
		go func() {
			defer attacher.Release()
			done <- projectRepo.SetPipelineBackend(ctx, attacher, &backend)
		}()
		require.Eventually(t, func() bool {
			var waiting bool
			err := db.QueryRow(ctx, "SELECT cardinality(pg_blocking_pids($1)) > 0", pid).Scan(&waiting)
			return err == nil && waiting
		}, 2*time.Second, 10*time.Millisecond)
		require.NoError(t, update.Commit(ctx))
		require.ErrorIs(t, <-done, projects.ErrPipelineBackendDataSourceUnavailable)
	})
	exec("UPDATE data_sources SET read_only=false WHERE id=3964")
	gitReadOnly := mcpStructuredResult(t, legacy(machine, tool, args("update-git", readOnly), http.StatusOK))
	require.JSONEq(t, `{"data_source_slug":"update-git","name":"Original Git","read_only":true}`, gitReadOnly)
	require.ErrorIs(t, projectRepo.SetPipelineBackend(t.Context(), db, &backend), projects.ErrPipelineBackendDataSourceUnavailable)
	const changeHost = `{"config":{"host":"replacement.example.test","port":5432,"database":"fixture"}}`
	const restoreWrite = `{"read_only":false}`
	request(t, http.MethodPatch, path, writer, changeHost, http.StatusForbidden)
	requireMCPErrorCode(t, call(writer, tool, args("update-connection", changeHost), http.StatusOK), "VALIDATION_FAILED")
	request(t, http.MethodPatch, path, writer, restoreWrite, http.StatusForbidden)
	requireMCPErrorCode(t, call(writer, tool, args("update-connection", restoreWrite), http.StatusOK), "VALIDATION_FAILED")

	t.Run("changes only supported connection timeouts without credential release", func(t *testing.T) {
		const pgConfig = `{"host":"update.example.test","port":5432,"database":"fixture","ssl_mode":"verify-full"}`
		const httpConfig = `{"base_url":"https://update.example.test","health_path":"/health?fixture=synthetic-private-timeout","timeout_seconds":10}`
		exec(`
INSERT INTO credentials (id,organization_id,slug,kind,status,credential_type,encrypted_payload)
 VALUES (3965,10,'update-http-key','static_secret','active','http','synthetic-unresolvable-http-key'::bytea);
INSERT INTO data_sources (id,organization_id,credential_id,slug,name,type,config,is_active,read_only,last_tested_at,connection_test_revision) VALUES
 (3966,10,3961,'update-pg-timeout','Postgres timeout fixture','postgres','` + pgConfig + `',true,false,'2026-01-02T03:04:05Z',21),
 (3967,10,3965,'update-http-timeout','HTTP timeout fixture','http','` + httpConfig + `',true,true,'2026-01-02T03:04:05Z',31);
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10, actor.member, actor.key, role_id, 'resource', 'datasources', source_id
FROM (VALUES (19,NULL::bigint),(NULL::bigint,15)) actor(member,key)
CROSS JOIN (VALUES (3961),(3962)) roles(role_id)
CROSS JOIN (VALUES (3966),(3967)) sources(source_id);`)
		const pgSource = "update-pg-timeout"
		const httpSource = "update-http-timeout"
		pgPath := strings.Replace(path, "update-connection", pgSource, 1)
		const pgTimeout = `{"connection_timeout_seconds":2e1}`
		requireMCPErrorCode(t, call(reader, tool, args(pgSource, pgTimeout), http.StatusOK), "AUTH_FORBIDDEN")
		requireMCPErrorCode(t, call(writer, tool, args(pgSource, `{"connection_timeout_seconds":20,"config":{"host":"other.example.test","port":5432,"database":"fixture"}}`), http.StatusOK), "VALIDATION_FAILED")
		request(t, http.MethodPatch, pgPath, writer, `{"connection_timeout_seconds":301}`, http.StatusBadRequest)
		require.JSONEq(t, `{"data_source_slug":"update-pg-timeout","name":"Postgres timeout fixture","read_only":false}`,
			mcpStructuredResult(t, call(writer, tool, args(pgSource, pgTimeout), http.StatusOK)))
		var storedTimeout int
		require.NoError(t, db.QueryRow(t.Context(), `SELECT (config->>'connect_timeout')::int FROM data_sources WHERE id=3966`).Scan(&storedTimeout))
		require.Equal(t, 20, storedTimeout)
		require.Contains(t, request(t, http.MethodPatch, pgPath, writer, `{"connection_timeout_seconds":0.0}`, http.StatusOK), "Postgres timeout fixture")
		httpPath := strings.Replace(path, "update-connection", httpSource, 1)
		require.NotContains(t, request(t, http.MethodGet, httpPath, writer, "", http.StatusOK), "synthetic-private-timeout")
		const newHTTPTimeout = `{"connection_timeout_seconds":45.0}`
		require.JSONEq(t, `{"data_source_slug":"update-http-timeout","name":"HTTP timeout fixture","read_only":true}`,
			mcpStructuredResult(t, legacy(machine, tool, args(httpSource, newHTTPTimeout), http.StatusOK)))
		var preserved int
		require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM data_sources
WHERE is_active AND last_tested_at='2026-01-02T03:04:05Z' AND test_error IS NULL AND
 ((id=3966 AND config=$1::jsonb AND NOT read_only AND credential_id=3961 AND connection_test_revision=23)
  OR (id=3967 AND config=$2::jsonb AND read_only AND credential_id=3965 AND connection_test_revision=32))`,
			pgConfig, strings.Replace(httpConfig, `"timeout_seconds":10`, `"timeout_seconds":45`, 1)).Scan(&preserved))
		require.Equal(t, 2, preserved)
	})

	request(t, http.MethodPatch, path, writer, deactivate, http.StatusForbidden)
	requireMCPErrorCode(t, call(writer, tool, args("update-connection", deactivate), http.StatusOK), "AUTH_FORBIDDEN")
	request(t, http.MethodPatch, snowflakePath, reader, deactivate, http.StatusForbidden)
	requireMCPErrorCode(t, call(reader, tool, args("update-snowflake", deactivate), http.StatusOK), "AUTH_FORBIDDEN")
	requireMCPErrorCode(t, call(writer, tool, args("update-snowflake", snowflakeTimeout), http.StatusOK), "AUTH_FORBIDDEN")
	request(t, http.MethodPatch, snowflakePath, writer, activate, http.StatusForbidden)
	requireMCPErrorCode(t, call(writer, tool, args("update-snowflake", activate), http.StatusOK), "VALIDATION_FAILED")
	checkSnowflakeState := func(expectedActive bool, wantBindingState string) {
		t.Helper()
		var active, desired, connectionTestUnchanged bool
		var bindingState string
		require.NoError(t, db.QueryRow(t.Context(), `SELECT ds.is_active, b.desired, b.state,
 ds.last_tested_at='2026-01-02T03:04:05Z' AND ds.test_error IS NULL
FROM data_sources ds JOIN snowflake_wif_bindings b ON b.data_source_id=ds.id WHERE ds.id=3965`).Scan(&active, &desired, &bindingState, &connectionTestUnchanged))
		require.Equal(t, expectedActive, active)
		require.Equal(t, expectedActive, desired)
		require.Equal(t, wantBindingState, bindingState)
		require.True(t, connectionTestUnchanged)
	}
	audit.unavailable = true
	request(t, http.MethodPatch, snowflakePath, writer, deactivate, http.StatusInternalServerError)
	audit.unavailable = false
	checkSnowflakeState(true, "ready")
	require.Contains(t, request(t, http.MethodPatch, snowflakePath, writer, deactivate, http.StatusOK), `"is_active":false`)
	checkSnowflakeState(false, "revoking")
	for _, tc := range []struct {
		invoke mcpFixtureCall
		token  string
	}{{call, writer}, {legacy, machine}} {
		exec(`UPDATE data_sources SET is_active=true WHERE id=3965;
UPDATE snowflake_wif_bindings SET desired=true,state='ready',verified_at=now() WHERE data_source_id=3965;`)
		result := mcpStructuredResult(t, tc.invoke(tc.token, tool, args("update-snowflake", deactivate), http.StatusOK))
		require.JSONEq(t, `{"data_source_slug":"update-snowflake","name":"Synthetic Snowflake","read_only":false,"is_active":false}`, result)
		checkSnowflakeState(false, "revoking")
	}
	var userDeactivations, machineDeactivations int
	require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FILTER (WHERE actor_type='user' AND actor_slug='member'),
 count(*) FILTER (WHERE actor_type='api_key' AND actor_slug='worker') FROM events
 WHERE organization_id=10 AND entity_slug='update-snowflake' AND event_class='security_audit' AND action='update'`).Scan(&userDeactivations, &machineDeactivations))
	require.Equal(t, 2, userDeactivations)
	require.Equal(t, 1, machineDeactivations)

	audit.unavailable = true
	request(t, http.MethodPatch, path, writer, readOnly, http.StatusInternalServerError)
	requireMCPErrorCode(t, call(writer, tool, args("update-connection", rename), http.StatusOK), "INTERNAL_SERVER_ERROR")
	audit.unavailable = false
	exec(`UPDATE data_sources SET config=jsonb_set(config,'{host}','"legacy@update.example.test"') WHERE id=3961`)
	request(t, http.MethodPatch, path, writer, rename, http.StatusInternalServerError)
	exec(`UPDATE data_sources SET config=jsonb_set(config,'{host}','"update.example.test"') WHERE id=3961`)
	original := request(t, http.MethodGet, path, writer, "", http.StatusOK)
	require.Contains(t, original, "Original local")
	require.Contains(t, original, `"read_only":false`)

	modern := mcpStructuredResult(t, call(writer, tool, args("update-connection", rename), http.StatusOK))
	require.JSONEq(t, `{"data_source_slug":"update-connection","name":"Renamed through MCP","read_only":false}`, modern)
	require.Contains(t, request(t, http.MethodGet, path, writer, "", http.StatusOK), "Renamed through MCP")
	older := mcpStructuredResult(t, legacy(machine, tool, args("update-connection", readOnly), http.StatusOK))
	require.JSONEq(t, `{"data_source_slug":"update-connection","name":"Renamed through MCP","read_only":true}`, older)
	require.Contains(t, request(t, http.MethodGet, path, machine, "", http.StatusOK), `"read_only":true`)
	rest := request(t, http.MethodPatch, path, writer, `{"name":"Updated through REST"}`, http.StatusOK)
	require.Contains(t, rest, "Updated through REST")
	require.Contains(t, rest, `"schema_included":false`)
	for _, result := range []string{modern, older, rest} {
		require.NotContains(t, result, "synthetic-private")
		require.NotContains(t, result, "synthetic-unresolvable")
	}

	var preserved, userEvents, machineEvents int
	require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM data_sources WHERE
 (id=3961 AND name='Updated through REST' AND connection_test_revision=12 AND is_active AND read_only
  AND last_tested_at='2026-01-02T03:04:05Z' AND test_error='synthetic-private-diagnostic' AND credential_id=3961
  AND config->>'password'='synthetic-private-config')
 OR (id=3962 AND name='Original foreign') OR (id=3963 AND name='Original sibling') OR (id=3964 AND read_only AND last_tested_at IS NULL)`).Scan(&preserved))
	require.Equal(t, 4, preserved)
	require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FILTER (WHERE actor_type='user' AND actor_slug='member'),
 count(*) FILTER (WHERE actor_type='api_key' AND actor_slug='worker') FROM events
 WHERE organization_id=10 AND entity_slug='update-connection' AND event_class='security_audit' AND action='update'`).Scan(&userEvents, &machineEvents))
	require.Equal(t, 2, userEvents)
	require.Equal(t, 1, machineEvents)

	t.Run("configuration edit opens only authorized saved connection settings", func(t *testing.T) {
		const prepareTool = "prepare_data_source_configuration_edit"
		const preparePath = path + "/configuration-edit"
		const prepareArgs = `{"path":{"ds_slug":"update-connection"}}`
		request(t, http.MethodGet, preparePath, reader, "", http.StatusForbidden)
		requireMCPErrorCode(t, call(reader, prepareTool, prepareArgs, http.StatusOK), "AUTH_FORBIDDEN")
		requireMCPErrorCode(t, call(writer, prepareTool, `{"path":{"ds_slug":"update-sibling"}}`, http.StatusOK), "AUTH_FORBIDDEN")
		raw := request(t, http.MethodGet, preparePath, writer, "", http.StatusOK)
		require.JSONEq(t, raw, mcpStructuredResult(t, call(writer, prepareTool, prepareArgs, http.StatusOK)))
		require.JSONEq(t, raw, mcpStructuredResult(t, legacy(machine, prepareTool, prepareArgs, http.StatusOK)))
		var edit api.DataSourceConfigurationEdit
		require.NoError(t, json.Unmarshal([]byte(raw), &edit))
		require.Regexp(t, `^https://[^/]+/orgs/first/data-sources/update-connection\?section=settings$`, edit.SettingsUrl)
		require.NotContains(t, raw, "synthetic-private")
		requireMCPErrorCode(t, call(writer, prepareTool, `{"path":{"ds_slug":"update-http-timeout"}}`, http.StatusOK), "MCP_CAPABILITY_UNAVAILABLE")
		var auditCount int
		require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM events
WHERE organization_id=10 AND entity_slug='update-connection' AND event_class='security_audit' AND action='update'`).Scan(&auditCount))
		require.Equal(t, userEvents+machineEvents, auditCount)
	})

	t.Run("write mode preparation hands off the exact saved revision", func(t *testing.T) {
		const prepareTool = "prepare_data_source_write_mode_restoration"
		const preparePath = path + "/restore-write-mode"
		const prepareArgs = `{"path":{"ds_slug":"update-connection"}}`
		request(t, http.MethodGet, preparePath, reader, "", http.StatusForbidden)
		requireMCPErrorCode(t, call(reader, prepareTool, prepareArgs, http.StatusOK), "AUTH_FORBIDDEN")
		requireMCPErrorCode(t, call(writer, prepareTool, `{"path":{"ds_slug":"update-sibling"}}`, http.StatusOK), "AUTH_FORBIDDEN")
		raw := request(t, http.MethodGet, preparePath, writer, "", http.StatusOK)
		for _, client := range []struct {
			token string
			call  mcpFixtureCall
		}{{writer, call}, {machine, legacy}} {
			require.JSONEq(t, raw, mcpStructuredResult(t, client.call(client.token, prepareTool, prepareArgs, http.StatusOK)))
		}
		var reviewed api.DataSourceWriteModeReview
		require.NoError(t, json.Unmarshal([]byte(raw), &reviewed))
		require.Contains(t, reviewed.ReviewUrl, "/orgs/first/data-sources/update-connection/restore-write-mode/review?review=")
		require.NotContains(t, raw, "synthetic-private")
		exec(`UPDATE data_sources SET connection_test_revision=connection_test_revision+1 WHERE id=3961`)
		var current api.DataSourceWriteModeReview
		require.NoError(t, json.Unmarshal([]byte(request(t, http.MethodGet, preparePath, writer, "", http.StatusOK)), &current))
		require.NotEqual(t, reviewed.ReviewDigest, current.ReviewDigest)
		confirm := fmt.Sprintf(`{"read_only":false,"write_mode_review_digest":%q}`, current.ReviewDigest)
		request(t, http.MethodPatch, path, writer, confirm, http.StatusForbidden)
		requireMCPErrorCode(t, legacy(machine, tool, args("update-connection", confirm), http.StatusOK), "VALIDATION_FAILED")
		var readOnly bool
		require.NoError(t, db.QueryRow(t.Context(), `SELECT read_only FROM data_sources WHERE id=3961`).Scan(&readOnly))
		require.True(t, readOnly)
	})
}
