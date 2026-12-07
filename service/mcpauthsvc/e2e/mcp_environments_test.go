package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	transport "github.com/Braidplane/braidplane-core/transport/http"
)

func checkMCPEnvironmentCatalog(t *testing.T, db *pgxpool.Pool, server *transport.Server, tokens *mcpauthsvc.TokenService,
	user, machine, readOnly, nativeKey string, rest func(*testing.T, string, string, string, string, int) string, audit *projectAudit,
) {
	t.Helper()
	exec := func(statement string) {
		t.Helper()
		_, err := db.Exec(t.Context(), statement)
		require.NoError(t, err)
	}
	exec(`
INSERT INTO roles (id,organization_id,name,slug) VALUES (6201,10,'MCP environment fixture','mcp-environment-fixture');
INSERT INTO permissions (resource,action)
VALUES ('environments','read'),('environments','update'),('environments','create'),('environments','delete') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id)
SELECT 6201,id FROM permissions WHERE resource='environments' AND action IN ('read','update','create','delete');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,6201,'organization','organizations',10),(10,NULL,15,6201,'organization','organizations',10);
INSERT INTO environments (id,organization_id,slug,name,protected)
VALUES (6202,20,'mcp-fixture','Other tenant environment',true);
`)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		_, err := db.Exec(ctx, `
DELETE FROM project_environments WHERE organization_id=10 AND environment_id IN
  (SELECT id FROM environments WHERE organization_id=10 AND slug='mcp-fixture');
DELETE FROM environments WHERE (organization_id IN (10,20) AND slug='mcp-fixture') OR (organization_id=10 AND id IN (6203,6204));
DELETE FROM authorization_scoped_grants WHERE role_id=6201;
DELETE FROM role_permissions WHERE role_id=6201;
DELETE FROM roles WHERE id=6201;
`)
		require.NoError(t, err)
	})

	call := newMCPFixtureCall(t, server, tokens)
	ok := func(token, name, args string) string {
		t.Helper()
		var reply struct {
			Result struct {
				IsError    bool            `json:"isError"`
				Structured json.RawMessage `json:"structuredContent"`
			} `json:"result"`
		}
		raw := call(token, name, args, http.StatusOK)
		require.NoError(t, json.Unmarshal([]byte(raw), &reply))
		require.False(t, reply.Result.IsError, "%s", raw)
		require.NotEmpty(t, reply.Result.Structured, "%s", raw)
		return string(reply.Result.Structured)
	}
	const (
		envPath         = `"path":{"environment_slug":"mcp-fixture"}`
		associationPath = `"path":{"project_slug":"visible","environment_slug":"mcp-fixture"}`
		projectPath     = `{"path":{"project_slug":"visible"},"query":{"limit":1.0}}`
		envREST         = "/organizations/first/environments/mcp-fixture"
		projectREST     = "/organizations/first/projects/visible/environments"
		create          = `{"body":{"slug":"mcp-fixture","name":"MCP fixture","color":"blue","protected":true}}`
		confirmation    = `"protected_environment_confirmation":"mcp-fixture"`
	)
	require.Contains(t, call(readOnly, "create_environment", create, http.StatusOK), "AUTH_FORBIDDEN")
	created := ok(user, "create_environment", create)
	require.Contains(t, created, "MCP fixture")
	require.JSONEq(t, rest(t, http.MethodGet, envREST, machine, "", http.StatusOK), created)
	require.JSONEq(t, rest(t, http.MethodGet, "/organizations/first/environments?limit=1", user, "", http.StatusOK),
		ok(user, "list_environments", `{"query":{"limit":1.0}}`))
	require.Contains(t, call(user, "create_environment", create, http.StatusOK), "ENVIRONMENT_ALREADY_EXISTS")

	const (
		variablePath = `"path":{"environment_slug":"mcp-fixture","runtime_variable_key":"REGION"}`
		variableREST = envREST + "/runtime-variables"
		secretPath   = `{"path":{"environment_slug":"mcp-fixture","environment_secret_key":"SERVICE_KEY"}}`
		secretREST   = envREST + "/secrets"
		secretValue  = "synthetic-secret-environment-plaintext"
		confirmed    = "?protected_environment_confirmation=mcp-fixture"
	)
	require.Contains(t, call(machine, "upsert_environment_runtime_variable",
		"{"+variablePath+`,"body":{"value_type":"text","value":"eu-fixture"}}`, http.StatusOK), "PROTECTED_ENVIRONMENT_CONFIRMATION_REQUIRED")
	storedVariable := ok(machine, "upsert_environment_runtime_variable",
		"{"+variablePath+`,"body":{"value_type":"text","value":"eu-fixture",`+confirmation+"}}")
	require.Contains(t, storedVariable, "eu-fixture")
	require.JSONEq(t, storedVariable, ok(readOnly, "get_environment_runtime_variable", "{"+variablePath+"}"))
	require.JSONEq(t, rest(t, http.MethodGet, variableREST+"?limit=1", user, "", http.StatusOK),
		ok(user, "list_environment_runtime_variables", "{"+envPath+`,"query":{"limit":1.0}}`))
	const (
		definitionPath  = `"path":{"runtime_variable_key":"REGION"}`
		definitionBody  = `"body":{"value_type":"text","required":true,"default_value":"fallback-region","create_only":true`
		definitionCheck = `"protected_environment_confirmations":["mcp-fixture"]`
		comparisonPath  = "/organizations/first/runtime-variable-comparison?used_key=REGION&used_key=UNSET_FIXTURE"
		comparisonArgs  = `{"query":{"used_key":["REGION","UNSET_FIXTURE"]}}`
	)
	require.Contains(t, call(user, "upsert_runtime_variable_definition", "{"+definitionPath+","+definitionBody+"}}", http.StatusOK), "PROTECTED_ENVIRONMENT_CONFIRMATION_REQUIRED")
	definition := "{" + definitionPath + "," + definitionBody + "," + definitionCheck + "}}"
	require.Contains(t, ok(user, "upsert_runtime_variable_definition", definition), "fallback-region")
	require.Contains(t, call(machine, "upsert_runtime_variable_definition", definition, http.StatusOK), "RUNTIME_VARIABLE_ALREADY_EXISTS")
	compared := ok(readOnly, "compare_runtime_variables", comparisonArgs)
	require.JSONEq(t, rest(t, http.MethodGet, comparisonPath, readOnly, "", http.StatusOK), compared)
	require.Contains(t, compared, "UNSET_FIXTURE")
	require.Contains(t, compared, "fallback-region")
	require.Contains(t, call(machine, "delete_runtime_variable_definition", "{"+definitionPath+"}", http.StatusOK), "PROTECTED_ENVIRONMENT_CONFIRMATION_REQUIRED")
	require.JSONEq(t, "{}", ok(machine, "delete_runtime_variable_definition", "{"+definitionPath+",\"query\":{"+definitionCheck+"}}"))
	require.JSONEq(t, storedVariable, ok(user, "get_environment_runtime_variable", "{"+variablePath+"}"))

	require.Contains(t, call(machine, "delete_environment_runtime_variable", "{"+variablePath+"}", http.StatusOK), "PROTECTED_ENVIRONMENT_CONFIRMATION_REQUIRED")
	require.JSONEq(t, "{}", ok(machine, "delete_environment_runtime_variable", "{"+variablePath+",\"query\":{"+confirmation+"}}"))
	require.NotContains(t, ok(user, "list_environment_runtime_variables", "{"+envPath+"}"), "REGION")

	storedSecret := rest(t, http.MethodPut, secretREST+"/SERVICE_KEY", nativeKey, `{"value":"`+secretValue+`",`+confirmation+"}", http.StatusOK)
	require.NotContains(t, storedSecret, secretValue)
	metadata := ok(readOnly, "get_environment_secret_metadata", secretPath)
	require.JSONEq(t, storedSecret, metadata)
	require.NotContains(t, metadata, `"value"`)
	metadata = ok(machine, "list_environment_secret_metadata", "{"+envPath+`,"query":{"limit":1.0}}`)
	require.JSONEq(t, rest(t, http.MethodGet, secretREST+"?limit=1", machine, "", http.StatusOK), metadata)
	require.NotContains(t, metadata, secretValue)
	rest(t, http.MethodDelete, secretREST+"/SERVICE_KEY"+confirmed, nativeKey, "", http.StatusNoContent)

	exec(`
DELETE FROM authorization_scoped_grants WHERE role_id=6201;
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10,a.member_id,a.api_key_id,6201,'resource','environments',e.id
FROM environments e CROSS JOIN (VALUES (19,NULL::bigint),(NULL::bigint,15)) a(member_id,api_key_id)
WHERE e.organization_id=10 AND e.slug='mcp-fixture';
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,6201,'project','projects',11),(10,NULL,15,6201,'project','projects',11);
`)
	require.Contains(t, call(user, "list_environments", `{}`, http.StatusOK), "AUTH_FORBIDDEN")
	require.Contains(t, call(user, "compare_runtime_variables", comparisonArgs, http.StatusOK), "AUTH_FORBIDDEN")
	for _, token := range []string{user, machine} {
		require.JSONEq(t, rest(t, http.MethodGet, envREST, token, "", http.StatusOK), ok(token, "get_environment", "{"+envPath+"}"))
		require.Contains(t, call(token, "get_environment", `{"path":{"slug":"second","environment_slug":"mcp-fixture"}}`, http.StatusOK), "VALIDATION_FAILED")
		require.Contains(t, call(token, "get_environment", `{"path":{"environment_slug":"catalog-qa"}}`, http.StatusOK), "AUTH_FORBIDDEN")
		noConfirmation := `{` + envPath + `,"body":{"name":"MCP fixture","color":"blue","protected":true}}`
		require.Contains(t, call(token, "update_environment", noConfirmation, http.StatusOK), "PROTECTED_ENVIRONMENT_CONFIRMATION_REQUIRED")
		removeProtection := `{` + envPath + `,"body":{"name":"MCP fixture","color":"blue","protected":false,` + confirmation + `}}`
		require.Contains(t, call(token, "update_environment", removeProtection, http.StatusOK), "ENVIRONMENT_PROTECTION_CHANGE_FORBIDDEN")
		updated := fmt.Sprintf(`{%s,"body":{"name":"Updated MCP fixture","color":"blue","protected":true,%s}}`, envPath, confirmation)
		require.Contains(t, ok(token, "update_environment", updated), "Updated MCP fixture")
		require.Contains(t, call(token, "enable_project_environment", `{"path":{"project_slug":"hidden","environment_slug":"mcp-fixture"},"body":{`+confirmation+`}}`, http.StatusOK), "AUTH_FORBIDDEN")
		require.Contains(t, call(token, "enable_project_environment", "{"+associationPath+"}", http.StatusOK), "PROTECTED_ENVIRONMENT_CONFIRMATION_REQUIRED")
		require.Contains(t, ok(token, "enable_project_environment", "{"+associationPath+",\"body\":{"+confirmation+"}}"), "Updated MCP fixture")
		require.JSONEq(t, rest(t, http.MethodGet, projectREST+"?limit=1", token, "", http.StatusOK), ok(token, "list_project_environments", projectPath))
		require.Contains(t, call(token, "disable_project_environment", "{"+associationPath+"}", http.StatusOK), "PROTECTED_ENVIRONMENT_CONFIRMATION_REQUIRED")
		require.JSONEq(t, "{}", ok(token, "disable_project_environment", "{"+associationPath+",\"query\":{"+confirmation+"}}"))
		require.NotContains(t, ok(token, "list_project_environments", projectPath), "mcp-fixture")
	}

	const tool = "delete_environment"
	requireMCPErrorCode(t, call(readOnly, tool, `{"path":{"environment_slug":"mcp-fixture"}}`, http.StatusOK), "AUTH_FORBIDDEN")
	requireMCPErrorCode(t, call(user, tool, `{"path":{"environment_slug":"catalog-qa"}}`, http.StatusOK), "AUTH_FORBIDDEN")
	rest(t, http.MethodDelete, "/organizations/second/environments/mcp-fixture"+confirmed, user, "", http.StatusUnauthorized)
	requireMCPErrorCode(t, call(user, tool, "{"+envPath+"}", http.StatusOK), "PROTECTED_ENVIRONMENT_CONFIRMATION_REQUIRED")
	require.Contains(t, rest(t, http.MethodDelete, envREST, machine, "", http.StatusBadRequest), "PROTECTED_ENVIRONMENT_CONFIRMATION_REQUIRED")
	exec(`
INSERT INTO environments (id,organization_id,slug,name)
VALUES (6203,10,'mcp-delete-machine','Machine deletion'),(6204,10,'mcp-delete-rest','REST deletion');
INSERT INTO authorization_scoped_grants (organization_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,15,6201,'resource','environments',6203),(10,15,6201,'resource','environments',6204);
`)
	rest(t, http.MethodPut, secretREST+"/DELETE_FIXTURE", nativeKey, `{"value":"synthetic-fixture",`+confirmation+"}", http.StatusOK)
	var credentialID int64
	require.NoError(t, db.QueryRow(t.Context(), `
SELECT s.credential_id FROM environment_secrets s JOIN environments e ON e.id=s.environment_id
WHERE e.organization_id=10 AND e.slug='mcp-fixture' AND s.key='DELETE_FIXTURE'
`).Scan(&credentialID))
	audits := len(audit.actors)
	concurrentWrite := startConcurrentEnvironmentSecretWrite(t, db)

	const deleteArgs = `{"path":{"environment_slug":"mcp-fixture"},"query":{"protected_environment_confirmation":"mcp-fixture","delete_reason":"synthetic cleanup"}}`
	requireMCPErrorCode(t, call(user, tool, deleteArgs, http.StatusOK), "CONFLICT")
	require.NoError(t, <-concurrentWrite)
	require.Len(t, audit.actors, audits)
	rest(t, http.MethodGet, envREST, user, "", http.StatusOK)
	require.JSONEq(t, "{}", ok(user, tool, deleteArgs))
	legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
	deleted := legacy(machine, tool, `{"path":{"environment_slug":"mcp-delete-machine"}}`, http.StatusOK)
	require.JSONEq(t, "{}", mcpStructuredResult(t, deleted))
	rest(t, http.MethodDelete, "/organizations/first/environments/mcp-delete-rest", machine, "", http.StatusNoContent)
	require.Equal(t, []model.EventActor{model.UserEventActor("member"), model.APIKeyEventActor("worker"), model.APIKeyEventActor("worker")}, audit.actors[audits:])

	var firstDeleted, secondRetained int
	var reasonStored bool
	require.NoError(t, db.QueryRow(t.Context(), `
SELECT count(*) FILTER (WHERE organization_id=10 AND deleted_at IS NOT NULL),
       count(*) FILTER (WHERE organization_id=20 AND deleted_at IS NULL),
       bool_or(organization_id=10 AND slug='mcp-fixture' AND delete_reason='synthetic cleanup')
FROM environments WHERE slug IN ('mcp-fixture','mcp-delete-machine','mcp-delete-rest')
`).Scan(&firstDeleted, &secondRetained, &reasonStored))
	require.Equal(t, 3, firstDeleted)
	require.Equal(t, 1, secondRetained)
	require.True(t, reasonStored)
	var credentialStatus string
	var payloadCleared bool
	var remainingSecrets int
	require.NoError(t, db.QueryRow(t.Context(), `
SELECT status, encrypted_payload IS NULL, (SELECT count(*) FROM environment_secrets WHERE credential_id=$1)
FROM credentials WHERE id=$1
`, credentialID).Scan(&credentialStatus, &payloadCleared, &remainingSecrets))
	require.Equal(t, "revoked", credentialStatus)
	require.True(t, payloadCleared)
	require.Zero(t, remainingSecrets)
	require.NoError(t, db.QueryRow(t.Context(), `
SELECT status, encrypted_payload IS NULL, (SELECT count(*) FROM environment_secrets WHERE credential_id=c.id)
FROM credentials c WHERE organization_id=10 AND slug='mcp-delete-concurrent-secret'
`).Scan(&credentialStatus, &payloadCleared, &remainingSecrets))
	require.Equal(t, "revoked", credentialStatus)
	require.True(t, payloadCleared)
	require.Zero(t, remainingSecrets)
}

func startConcurrentEnvironmentSecretWrite(t *testing.T, db *pgxpool.Pool) <-chan error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	tx, err := db.Begin(ctx)
	require.NoError(t, err)
	var environmentID int64
	err = tx.QueryRow(ctx, `
UPDATE environments SET updated_at=updated_at WHERE organization_id=10 AND slug='mcp-fixture' RETURNING id
`).Scan(&environmentID)
	if err != nil {
		_ = tx.Rollback(context.WithoutCancel(ctx))
		t.Fatal(err)
	}
	writerPID := int64(tx.Conn().PgConn().PID())
	done := make(chan error, 1)
	finished := make(chan struct{})
	t.Cleanup(func() {
		cancel()
		<-finished
	})
	go func() {
		defer close(finished)
		defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			var deleteWaiting bool
			err := db.QueryRow(ctx, `
SELECT EXISTS (SELECT 1 FROM pg_stat_activity
WHERE datname=current_database() AND wait_event_type='Lock' AND $1::bigint=ANY(pg_blocking_pids(pid)))
`, writerPID).Scan(&deleteWaiting)
			if err != nil {
				done <- err
				return
			}
			if deleteWaiting {
				break
			}
			select {
			case <-ticker.C:
			case <-ctx.Done():
				done <- ctx.Err()
				return
			}
		}

		_, err := tx.Exec(ctx, `
WITH created AS (
  INSERT INTO credentials (organization_id,slug,kind,credential_type,status,encrypted_payload)
  VALUES (10,'mcp-delete-concurrent-secret','static_secret','environment_secret','active','synthetic'::bytea)
  RETURNING id
)
INSERT INTO environment_secrets (organization_id,environment_id,credential_id,key)
SELECT 10,$1,id,'CONCURRENT_DELETE_FIXTURE' FROM created
`, environmentID)
		if err == nil {
			err = tx.Commit(ctx)
		}
		done <- err
	}()
	return done
}

func checkMCPEnvironmentSecretDeletion(t *testing.T, db *pgxpool.Pool, server *transport.Server, tokens *mcpauthsvc.TokenService,
	user, machine, readOnly string, rest func(*testing.T, string, string, string, string, int) string, audit *projectAudit,
) {
	t.Helper()
	_, err := db.Exec(t.Context(), `
INSERT INTO roles (id,organization_id,name,slug) VALUES (6230,10,'Secret deletion fixture','secret-delete-fixture');
INSERT INTO permissions (resource,action) VALUES ('environments','delete') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id)
SELECT 6230,id FROM permissions WHERE (resource,action)=('environments','delete');
INSERT INTO environments (id,organization_id,slug,name,protected)
VALUES (6230,10,'secret-delete','Secret deletion fixture',true),(6231,20,'secret-delete','Foreign environment',true);
INSERT INTO credentials (id,organization_id,slug,kind,credential_type,status,encrypted_payload) VALUES
  (6230,10,'secret-delete-user','static_secret','environment_secret','active','synthetic'::bytea),
  (6231,10,'secret-delete-machine','static_secret','environment_secret','active','synthetic'::bytea),
  (6232,10,'secret-delete-rest','static_secret','environment_secret','active','synthetic'::bytea),
  (6233,10,'secret-delete-sibling','static_secret','environment_secret','active','synthetic'::bytea),
  (6234,20,'secret-delete-user','static_secret','environment_secret','active','synthetic'::bytea);
INSERT INTO environment_secrets (id,organization_id,environment_id,credential_id,key) VALUES
  (6230,10,6230,6230,'USER_KEY'),(6231,10,6230,6231,'MACHINE_KEY'),(6232,10,6230,6232,'REST_KEY'),
  (6233,10,6230,6233,'SIBLING_KEY'),(6234,20,6231,6234,'USER_KEY');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id) VALUES
  (10,19,NULL,6230,'resource','environment_secrets',6230),
  (10,NULL,15,6230,'resource','environment_secrets',6231),
  (10,NULL,15,6230,'resource','environment_secrets',6232);
`)
	require.NoError(t, err)
	audits := len(audit.actors)
	t.Cleanup(func() {
		audit.actors = audit.actors[:audits]
		_, err := db.Exec(context.WithoutCancel(t.Context()), `
DELETE FROM authorization_scoped_grants WHERE role_id=6230;
DELETE FROM roles WHERE id=6230;
DELETE FROM environment_secrets WHERE id BETWEEN 6230 AND 6234;
DELETE FROM credentials WHERE id BETWEEN 6230 AND 6234;
DELETE FROM environments WHERE id IN (6230,6231);
`)
		require.NoError(t, err)
	})
	const tool = "delete_environment_secret"
	const path = "/organizations/first/environments/secret-delete/secrets/"
	const confirm = "?protected_environment_confirmation=secret-delete"
	modern := newMCPFixtureCall(t, server, tokens)
	legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
	args := func(key string) string {
		return fmt.Sprintf(`{"path":{"environment_slug":"secret-delete","environment_secret_key":%q},"query":{"protected_environment_confirmation":"secret-delete"}}`, key)
	}
	requireMCPErrorCode(t, modern(readOnly, tool, args("USER_KEY"), http.StatusOK), "AUTH_FORBIDDEN")
	requireMCPErrorCode(t, modern(user, tool, args("MACHINE_KEY"), http.StatusOK), "AUTH_FORBIDDEN")
	requireMCPErrorCode(t, legacy(machine, tool, args("SIBLING_KEY"), http.StatusOK), "AUTH_FORBIDDEN")
	rest(t, http.MethodDelete, path+"SIBLING_KEY"+confirm, machine, "", http.StatusForbidden)
	rest(t, http.MethodDelete, "/organizations/second/environments/secret-delete/secrets/USER_KEY"+confirm, user, "", http.StatusUnauthorized)
	requireMCPErrorCode(t, modern(user, tool, `{"path":{"environment_slug":"secret-delete","environment_secret_key":"USER_KEY"}}`, http.StatusOK), "PROTECTED_ENVIRONMENT_CONFIRMATION_REQUIRED")
	require.Contains(t, rest(t, http.MethodDelete, path+"REST_KEY", machine, "", http.StatusBadRequest), "PROTECTED_ENVIRONMENT_CONFIRMATION_REQUIRED")
	require.Len(t, audit.actors, audits)

	require.JSONEq(t, "{}", mcpStructuredResult(t, modern(user, tool, args("USER_KEY"), http.StatusOK)))
	require.JSONEq(t, "{}", mcpStructuredResult(t, legacy(machine, tool, args("MACHINE_KEY"), http.StatusOK)))
	rest(t, http.MethodDelete, path+"REST_KEY"+confirm, machine, "", http.StatusNoContent)
	require.Equal(t, []model.EventActor{model.UserEventActor("member"), model.APIKeyEventActor("worker"), model.APIKeyEventActor("worker")}, audit.actors[audits:])

	var revoked, unaffected, remaining int
	require.NoError(t, db.QueryRow(t.Context(), `
SELECT count(*) FILTER (WHERE id BETWEEN 6230 AND 6232 AND status='revoked' AND encrypted_payload IS NULL),
       count(*) FILTER (WHERE id IN (6233,6234) AND status='active' AND encrypted_payload IS NOT NULL),
       (SELECT count(*) FROM environment_secrets WHERE id BETWEEN 6230 AND 6234)
FROM credentials WHERE id BETWEEN 6230 AND 6234
`).Scan(&revoked, &unaffected, &remaining))
	require.Equal(t, 3, revoked)
	require.Equal(t, 2, unaffected)
	require.Equal(t, 2, remaining)
}
