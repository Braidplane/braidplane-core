package e2e

import (
	"context"
	"net/http"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

func checkDelegatedProofActivation(t *testing.T, db *pgxpool.Pool, user, machine, native string,
	request func(*testing.T, string, string, string, string, int) string, setAvailable func(bool), calls ...mcpFixtureCall,
) {
	t.Helper()
	ctx := t.Context()
	exec := func(statement string) {
		t.Helper()
		_, err := db.Exec(ctx, statement)
		require.NoError(t, err)
	}
	exec(`WITH installation AS (
    INSERT INTO github_app_installations(organization_id,installation_id,account_id,account_login,account_type,repository_selection)
    VALUES (10,9571,9572,'proof-fixture','Organization','selected') RETURNING id
)
INSERT INTO github_app_repositories(organization_id,installation_id,repository_id,full_name,owner_login,name)
SELECT 10,id,9573,'proof-fixture/etl','proof-fixture','etl' FROM installation;
INSERT INTO credentials(id,organization_id,slug,kind,status,encrypted_payload)
VALUES (9571,10,'proof-activation','static_secret','active','synthetic'::bytea);
INSERT INTO data_sources(id,organization_id,credential_id,slug,name,type,config,is_active)
VALUES (9571,10,9571,'proof-activation','Proof fixture','github','{"repository":{"id":"9573"}}',true);
INSERT INTO projects(id,organization_id,slug,name,pipeline_backend_data_source_id,pipeline_backend_repo,pipeline_backend_tracked_branch,pipeline_backend_pipeline_dir)
VALUES (9571,10,'proof-activation','Proof fixture',9571,'https://github.com/proof-fixture/etl','main','pipelines');
INSERT INTO project_environments(id,organization_id,project_id,environment_id) VALUES (9571,10,9571,71);
INSERT INTO roles(id,organization_id,name,slug) VALUES
    (9571,10,'Proof source','proof-activation-source'), (9572,10,'Proof pipelines','proof-activation-pipelines'),
    (9573,10,'Proof project','proof-activation-project'), (9574,10,'Proof environment','proof-activation-environment');
INSERT INTO permissions(resource,action) VALUES
    ('environments','read'), ('datasources','read'), ('datasources','update'),('pipelines','read'),('pipelines','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions(role_id,permission_id)
SELECT CASE resource WHEN 'datasources' THEN 9571 WHEN 'pipelines' THEN 9572 WHEN 'projects' THEN 9573 ELSE 9574 END,id
FROM permissions WHERE (resource,action) IN (('datasources','read'),('datasources','update'),('pipelines','read'),('pipelines','update'),('projects','read'),('environments','read'));
INSERT INTO authorization_scoped_grants(organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id) VALUES
    (10,19,NULL,9571,'resource','datasources',9571), (10,NULL,15,9571,'resource','datasources',9571),
    (10,19,NULL,9572,'organization','organizations',10), (10,NULL,15,9572,'organization','organizations',10),
    (10,19,NULL,9573,'resource','projects',9571), (10,NULL,15,9573,'resource','projects',9571);`)
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(ctx), `DELETE FROM proof_change_candidate_mappings WHERE data_source_id=9571;
DELETE FROM authorization_scoped_grants WHERE role_id BETWEEN 9571 AND 9574;
DELETE FROM role_permissions WHERE role_id BETWEEN 9571 AND 9574;
DELETE FROM roles WHERE id BETWEEN 9571 AND 9574;
DELETE FROM project_environments WHERE id=9571;
DELETE FROM projects WHERE id=9571;
DELETE FROM data_sources WHERE id=9571;
DELETE FROM credentials WHERE id=9571;
DELETE FROM github_app_repositories WHERE organization_id=10 AND repository_id=9573;
DELETE FROM github_app_installations WHERE organization_id=10 AND installation_id=9571;`)
		require.NoError(t, err)
	})
	const path = "/organizations/first/data-sources/proof-activation/proof/activation"
	const tool = "enable_data_source_proof"
	const body = `{"expected_repository_id":"9573","targets":[{"project_slug":"proof-activation","environment_slug":"catalog-qa","target_ref":"refs/heads/main","pipeline_path":"pipelines/runs.yaml"}]}`
	const args = `{"path":{"ds_slug":"proof-activation"},"body":` + body + `}`
	const response = `{"data_source_slug":"proof-activation","enabled":true,"publish_checks":false}`
	request(t, http.MethodPost, path, native, body, http.StatusForbidden)
	request(t, http.MethodPost, path, user, body, http.StatusForbidden)
	for _, call := range calls {
		requireMCPErrorCode(t, call(user, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
	}
	exec(`INSERT INTO authorization_scoped_grants(organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id) VALUES
    (10,19,NULL,9574,'resource','project_environments',9571), (10,NULL,15,9574,'resource','project_environments',9571);`)
	require.JSONEq(t, response, request(t, http.MethodPost, path, user, body, http.StatusOK))
	for _, call := range calls {
		require.JSONEq(t, response, mcpStructuredResult(t, call(user, tool, args, http.StatusOK)))
	}
	var ownedUser bool
	var count int
	require.NoError(t, db.QueryRow(ctx, `SELECT count(*),bool_and(origin.user_grant_id=credential.grant_id)
FROM proof_change_candidate_mappings mapping JOIN proof_change_mapping_delegations origin ON origin.mapping_id=mapping.id
CROSS JOIN mcp_oauth_credentials credential WHERE mapping.data_source_id=9571 AND credential.credential_hash=$1`,
		oauthflow.HashState(user)).Scan(&count, &ownedUser))
	require.Equal(t, 1, count)
	require.True(t, ownedUser)

	require.JSONEq(t, response, mcpStructuredResult(t, calls[1](machine, tool, args, http.StatusOK)))
	var owner, client string
	var mappingID int64
	require.NoError(t, db.QueryRow(ctx, `SELECT mapping.id,origin.principal_id,origin.machine_client_id
FROM proof_change_candidate_mappings mapping JOIN proof_change_mapping_delegations origin ON origin.mapping_id=mapping.id
WHERE mapping.data_source_id=9571 AND mapping.disabled_at IS NULL`).Scan(&mappingID, &owner, &client))
	require.Equal(t, "api_key:15", owner)
	require.NotEmpty(t, client)
	_, err := authorization.CheckStandingProofMapping(ctx, db, "first", mappingID)
	require.NoError(t, err)
	exec(`DELETE FROM authorization_scoped_grants WHERE role_id=9574 AND api_key_id=15`)
	_, err = authorization.CheckStandingProofMapping(ctx, db, "first", mappingID)
	require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)

	setAvailable(false)
	t.Cleanup(func() { setAvailable(true) })
	require.Contains(t, request(t, http.MethodPost, path, user, body, http.StatusServiceUnavailable), "PROOF_ACTIVATION_UNAVAILABLE")
	for _, call := range calls {
		requireMCPErrorCode(t, call(user, tool, args, http.StatusOK), "MCP_CAPABILITY_UNAVAILABLE")
	}
}
