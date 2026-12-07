package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
)

func checkReviewedDeployment(t *testing.T, db *pgxpool.Pool, readOnly, writer, machine, hash string,
	request func(*testing.T, string, string, string, string, int) string, modern, legacy mcpFixtureCall, admission *observedAdmission,
) {
	t.Helper()
	const (
		target = "/organizations/first/projects/visible/environments/reviewed-deploy-qa/pipelines/catalog"
		tool   = "confirm_pipeline_deployment"
	)
	exec := func(statement string) {
		t.Helper()
		_, err := db.Exec(t.Context(), statement)
		require.NoError(t, err)
	}
	exec(`
INSERT INTO environments (id,organization_id,slug,name,protected) VALUES (2150,10,'reviewed-deploy-qa','Reviewed deployment QA',true);
INSERT INTO project_environments (id,organization_id,project_id,environment_id) VALUES (2150,10,11,2150);
INSERT INTO data_source_bindings (id,organization_id,project_id,pipeline_spec_id,project_environment_id,data_source_ref_id,data_source_id)
VALUES (2150,10,11,71,2150,201,107);
INSERT INTO roles (id,organization_id,name,slug) VALUES (2150,10,'Reviewed deployment writer','reviewed-deployment-writer');
INSERT INTO permissions (resource,action) VALUES ('pipelines','update'),('pipelines','read'),('environments','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 2150,id FROM permissions
WHERE (resource,action) IN (('pipelines','update'),('pipelines','read'),('environments','read'));
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,2150,'resource','project_environments',2150),(10,NULL,15,2150,'resource','project_environments',2150),
       (10,19,NULL,202,'resource','data_source_bindings',2150),(10,NULL,15,202,'resource','data_source_bindings',2150);
`)
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(t.Context()), `
DELETE FROM authorization_scoped_grants WHERE role_id=2150 OR (role_id=202 AND target_kind='data_source_bindings' AND target_id=2150);
DELETE FROM pipeline_deployments WHERE project_environment_id=2150;
DELETE FROM data_source_bindings WHERE id=2150;
DELETE FROM project_environments WHERE id=2150;
DELETE FROM environments WHERE id=2150;
DELETE FROM roles WHERE id=2150;
`)
		require.NoError(t, err)
	})
	preview := func(token string) api.PipelineDeploymentPreview {
		t.Helper()
		var result api.PipelineDeploymentPreview
		raw := request(t, http.MethodPost, target+"/deployment:preview", token, fmt.Sprintf(`{"spec_hash":%q}`, hash), http.StatusOK)
		require.NoError(t, json.Unmarshal([]byte(raw), &result))
		require.Equal(t, hash, result.CandidateSpecHash)
		require.Len(t, result.CandidateTargets, 1)
		return result
	}
	body := func(p api.PipelineDeploymentPreview, confirmation string) string {
		t.Helper()
		return fmt.Sprintf(`{"spec_hash":%q,"preview_digest":%q,"expected_revision":%d,"protected_environment_confirmation":%q}`, hash, p.PreviewDigest, p.DeploymentRevision, confirmation)
	}
	args := func(body string) string {
		return fmt.Sprintf(`{"path":{"project_slug":"visible","environment_slug":"reviewed-deploy-qa","pipeline_slug":"catalog"},"body":%s}`, body)
	}
	checkRevision := func(want int64) {
		t.Helper()
		var revision int64
		require.NoError(t, db.QueryRow(t.Context(), `SELECT COALESCE(max(revision),0) FROM pipeline_deployments WHERE project_environment_id=2150`).Scan(&revision))
		require.Equal(t, want, revision)
	}
	p := preview(writer)
	changes := body(p, "reviewed-deploy-qa")
	requireMCPErrorCode(t, modern(readOnly, tool, args(changes), http.StatusOK), "AUTH_FORBIDDEN")
	requireMCPErrorCode(t, modern(writer, tool, args(fmt.Sprintf(`{"spec_hash":%q}`, hash)), http.StatusOK), "VALIDATION_FAILED")
	requireMCPErrorCode(t, modern(writer, tool, args(strings.TrimSuffix(changes, "}")+`,"expected_revision":0}`), http.StatusOK), "VALIDATION_FAILED")
	requireMCPErrorCode(t, modern(writer, tool, args(body(p, "catalog-qa")), http.StatusOK), "PROTECTED_ENVIRONMENT_CONFIRMATION_REQUIRED")
	request(t, http.MethodPost, strings.Replace(target, "/first/", "/second/", 1)+":deploy", writer, changes, http.StatusUnauthorized)
	request(t, http.MethodPost, target+":deploy", writer, fmt.Sprintf(`{"spec_hash":%q}`, hash), http.StatusForbidden)
	exec(`DELETE FROM authorization_scoped_grants WHERE role_id=203 AND member_id=19`)
	request(t, http.MethodPost, target+":deploy", writer, changes, http.StatusForbidden)
	exec(`INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
VALUES (10,19,203,'resource','queries',104)`)
	checkRevision(0)

	// Revoke only update after the request checks it. An in-transaction check must still reject the deployment.
	admission.afterWriteCheck = func(ctx context.Context) error {
		_, err := db.Exec(ctx, `DELETE FROM role_permissions rp USING permissions p
WHERE rp.role_id IN (72, 2150) AND rp.permission_id=p.id AND (p.resource,p.action)=('pipelines','update')`)
		return err
	}
	t.Cleanup(func() { admission.afterWriteCheck = nil })
	requireMCPErrorCode(t, modern(writer, tool, args(changes), http.StatusOK), "AUTH_FORBIDDEN")
	admission.afterWriteCheck = nil
	checkRevision(0)
	exec(`INSERT INTO role_permissions (role_id,permission_id) SELECT r.id,p.id FROM roles r CROSS JOIN permissions p
WHERE r.id IN (72, 2150) AND (p.resource,p.action)=('pipelines','update')`)

	var deployment api.PipelineDeployment
	require.NoError(t, json.Unmarshal([]byte(mcpStructuredResult(t, modern(writer, tool, args(changes), http.StatusOK))), &deployment))
	require.Equal(t, hash, deployment.CurrentVersionSpecHash)
	require.EqualValues(t, 1, deployment.Revision)
	require.Equal(t, api.EventActorType("user"), deployment.DeployedByActorType)
	require.Contains(t, request(t, http.MethodPost, target+":deploy", writer, changes, http.StatusConflict), "PIPELINE_DEPLOYMENT_PREVIEW_STALE")
	checkRevision(1)

	p = preview(machine)
	require.NoError(t, json.Unmarshal([]byte(mcpStructuredResult(t, legacy(machine, tool, args(body(p, "reviewed-deploy-qa")), http.StatusOK))), &deployment))
	require.EqualValues(t, 2, deployment.Revision)
	require.Equal(t, api.EventActorType("api_key"), deployment.DeployedByActorType)
	checkRevision(2)
	p = preview(writer)
	raw := request(t, http.MethodPost, target+":deploy", writer, body(p, "reviewed-deploy-qa"), http.StatusOK)
	require.NoError(t, json.Unmarshal([]byte(raw), &deployment))
	require.EqualValues(t, 3, deployment.Revision)
	checkRevision(3)
	var runs int
	require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM pipeline_runs WHERE project_environment_id=2150`).Scan(&runs))
	require.Zero(t, runs)
}
