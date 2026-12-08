package e2e

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/odcs"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
)

func checkReviewedCompiledDeployment(t *testing.T, db *pgxpool.Pool, writer, machine, hash, digest, projectionRevision string,
	request func(*testing.T, string, string, string, string, int) string, modern, legacy mcpFixtureCall,
) {
	t.Helper()
	const target = "/organizations/first/projects/visible/environments/reviewed-compiled-qa/pipelines/catalog"
	const confirmTool = "confirm_pipeline_deployment"
	exec := func(statement string) {
		t.Helper()
		_, err := db.Exec(t.Context(), statement)
		require.NoError(t, err)
	}
	exec(`
INSERT INTO environments (id,organization_id,slug,name,protected) VALUES (2160,10,'reviewed-compiled-qa','Reviewed compiled QA',true);
INSERT INTO project_environments (id,organization_id,project_id,environment_id) VALUES (2160,10,11,2160);
INSERT INTO data_source_bindings (id,organization_id,project_id,pipeline_spec_id,project_environment_id,data_source_ref_id,data_source_id)
VALUES (2160,10,11,71,2160,201,107);
INSERT INTO roles (id,organization_id,name,slug) VALUES (2160,10,'Reviewed compiled deployment writer','reviewed-compiled-writer');
INSERT INTO role_permissions (role_id,permission_id) SELECT 2160,id FROM permissions
WHERE (resource,action) IN (('pipelines','update'),('pipelines','read'),('environments','read'));
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,2160,'resource','project_environments',2160),(10,NULL,15,2160,'resource','project_environments',2160),
       (10,19,NULL,202,'resource','data_source_bindings',2160),(10,NULL,15,202,'resource','data_source_bindings',2160);
`)
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(t.Context()), `
DELETE FROM authorization_scoped_grants WHERE role_id=2160 OR (role_id=202 AND target_kind='data_source_bindings' AND target_id=2160);
DELETE FROM pipeline_deployments WHERE project_environment_id=2160;
DELETE FROM pipeline_deployment_resolutions WHERE project_environment_id=2160;
DELETE FROM pipeline_compiled_plans WHERE project_id=11 AND authored_spec_hash IN (SELECT spec_hash FROM pipeline_versions WHERE id IN (2161,2162));
DELETE FROM pipeline_versions WHERE id IN (2161,2162);
DELETE FROM data_source_bindings WHERE id=2160;
DELETE FROM project_environments WHERE id=2160;
DELETE FROM environments WHERE id=2160;
DELETE FROM roles WHERE id=2160;
`)
		require.NoError(t, err)
	})
	body := fmt.Sprintf(`{"spec_hash":%q,"compiled_plan_digest":%q}`, hash, digest)
	args := func(value string) string {
		return fmt.Sprintf(`{"path":{"project_slug":"visible","environment_slug":"reviewed-compiled-qa","pipeline_slug":"catalog"},"body":%s}`, value)
	}
	parsePreview := func(raw string) api.PipelineDeploymentPreview {
		t.Helper()
		var result api.PipelineDeploymentPreview
		require.NoError(t, json.Unmarshal([]byte(raw), &result))
		require.Equal(t, hash, result.CandidateSpecHash)
		require.Len(t, result.CandidateTargets, 1)
		require.NotContains(t, raw, "synthetic-private")
		return result
	}
	confirm := func(preview api.PipelineDeploymentPreview, plan string) string {
		return fmt.Sprintf(`{"spec_hash":%q,"compiled_plan_digest":%q,"preview_digest":%q,"expected_revision":%d,"protected_environment_confirmation":"reviewed-compiled-qa"}`,
			hash, plan, preview.PreviewDigest, preview.DeploymentRevision)
	}
	var resolutions int
	resolutionCount := func(want int) {
		t.Helper()
		require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM pipeline_deployment_resolutions WHERE project_environment_id=2160`).Scan(&resolutions))
		require.Equal(t, want, resolutions)
	}
	preview := parsePreview(request(t, http.MethodPost, target+"/deployment:preview", writer, body, http.StatusOK))
	require.Equal(t, preview, parsePreview(mcpStructuredResult(t, modern(writer, "preview_deployment_targets", args(body), http.StatusOK))))
	resolutionCount(0)

	exec(`DELETE FROM authorization_scoped_grants WHERE member_id=19 AND role_id=204 AND target_kind='contracts'`)
	requireMCPErrorCode(t, modern(writer, confirmTool, args(confirm(preview, digest)), http.StatusOK), "AUTH_FORBIDDEN")
	request(t, http.MethodPost, target+":deploy", writer, confirm(preview, digest), http.StatusForbidden)
	exec(`INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10,19,NULL,204,'resource','contracts',id FROM odcs_contracts WHERE project_id=11 AND slug='compile-contract'`)

	contractWriter, err := db.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = contractWriter.Rollback(context.WithoutCancel(t.Context())) }()
	_, err = contractWriter.Exec(t.Context(), `SELECT r.id FROM odcs_contract_revisions r
JOIN odcs_contracts c ON c.id=r.contract_id WHERE c.project_id=11 AND c.slug='compile-contract' AND r.slug='v1' FOR UPDATE OF r`)
	require.NoError(t, err)
	requireMCPErrorCode(t, modern(writer, confirmTool, args(confirm(preview, digest)), http.StatusOK), "PIPELINE_DEPLOYMENT_PREVIEW_STALE")
	require.NoError(t, contractWriter.Rollback(t.Context()))

	func() {
		var savedOperation json.RawMessage
		require.NoError(t, db.QueryRow(t.Context(), `SELECT data FROM queries WHERE id=104`).Scan(&savedOperation))
		_, err := db.Exec(t.Context(), `UPDATE queries SET data=jsonb_set(data,'{statement}','"synthetic-changed-after-preview"') WHERE id=104`)
		require.NoError(t, err)
		defer func() {
			_, err := db.Exec(context.WithoutCancel(t.Context()), `UPDATE queries SET data=$1 WHERE id=104`, savedOperation)
			require.NoError(t, err)
		}()
		requireMCPErrorCode(t, modern(writer, confirmTool, args(confirm(preview, digest)), http.StatusOK), "PIPELINE_DEPLOYMENT_TARGET_FORBIDDEN")
		resolutionCount(0)
	}()

	var deployed api.PipelineDeployment
	raw := mcpStructuredResult(t, modern(writer, confirmTool, args(confirm(preview, digest)), http.StatusOK))
	require.NoError(t, json.Unmarshal([]byte(raw), &deployed))
	require.NotNil(t, deployed.CurrentResolutionDigest)
	require.Equal(t, int64(1), deployed.Revision)
	resolutionCount(1)
	var storedDigest, storedCompiled string
	require.NoError(t, db.QueryRow(t.Context(), `SELECT digest,compiled_digest FROM pipeline_deployment_resolutions WHERE project_environment_id=2160`).Scan(&storedDigest, &storedCompiled))
	require.Equal(t, *deployed.CurrentResolutionDigest, storedDigest)
	require.Equal(t, digest, storedCompiled)
	requireMCPErrorCode(t, modern(writer, confirmTool, args(confirm(preview, digest)), http.StatusOK), "PIPELINE_DEPLOYMENT_PREVIEW_STALE")

	preview = parsePreview(mcpStructuredResult(t, legacy(machine, "preview_deployment_targets", args(body), http.StatusOK)))
	raw = mcpStructuredResult(t, legacy(machine, confirmTool, args(confirm(preview, digest)), http.StatusOK))
	require.NoError(t, json.Unmarshal([]byte(raw), &deployed))
	require.Equal(t, int64(2), deployed.Revision)
	require.Equal(t, api.EventActorType("api_key"), deployed.DeployedByActorType)
	preview = parsePreview(request(t, http.MethodPost, target+"/deployment:preview", writer, body, http.StatusOK))
	raw = request(t, http.MethodPost, target+":deploy", writer, confirm(preview, digest), http.StatusOK)
	require.NoError(t, json.Unmarshal([]byte(raw), &deployed))
	require.Equal(t, int64(3), deployed.Revision)
	resolutionCount(1)
	t.Run("reviews and reselects an eligible retained resolution", func(t *testing.T) {
		checkReviewedRetainedRollback(t, db, writer, machine, target, args, preview, hash, digest, storedDigest, request, modern, legacy)
	})
	t.Run("reconstructs the exact retained specialization", func(t *testing.T) {
		var authored []byte
		require.NoError(t, db.QueryRow(t.Context(), `SELECT spec_jsonb FROM pipeline_versions WHERE id=201`).Scan(&authored))
		pipeline, err := pipelinespec.Load("specialized.json", authored)
		require.NoError(t, err)
		pipeline.Steps[0].Query.OutputContractRef.RevisionSlug = "specialized"
		pipeline.Steps[0].Query.Parameters = nil
		authored, err = json.Marshal(pipeline)
		require.NoError(t, err)
		specializedHash := fmt.Sprintf("%x", sha256.Sum256(authored))
		_, err = db.Exec(t.Context(), `INSERT INTO pipeline_versions(id,project_id,pipeline_slug,spec_jsonb,spec_hash,git_commit_sha,source_path)
VALUES (2162,11,'catalog',$1,$2,repeat('e',40),'pipelines/specialized.json')`, authored, specializedHash)
		require.NoError(t, err)
		compilePath := "/organizations/first/projects/visible/pipelines/catalog/versions/" + specializedHash + "/compiled-plans?environment_slug=reviewed-compiled-qa"
		projection := fmt.Sprintf(`{"projection":{"inputs":[{"contract_slug":"compile-contract","revision_slug":"specialized","schema_object_id":"row","digest":%q,"mapping":{"id":"specialized-rows","representation":"rows","types":["object","integer","string"]},"variables":{"KIND":{"value":"integer","revision":"template-v1"}}}]}}`, projectionRevision)
		var compiledPlan api.PipelineCompiledPlan
		require.NoError(t, json.Unmarshal([]byte(request(t, http.MethodPost, compilePath, writer, projection, http.StatusOK)), &compiledPlan))
		newResolution := fmt.Sprintf(`{"spec_hash":%q,"compiled_plan_digest":%q,"resolution_inputs":{"KIND":{"value":"string","revision":"submitted-specialization-v2"}}}`, specializedHash, compiledPlan.Digest)
		withPreview := func(body string, v api.PipelineDeploymentPreview) string {
			return fmt.Sprintf(`%s,"preview_digest":%q,"expected_revision":%d,"protected_environment_confirmation":"reviewed-compiled-qa"}`, body[:len(body)-1], v.PreviewDigest, v.DeploymentRevision)
		}
		review := func(token, body string, call mcpFixtureCall) api.PipelineDeploymentPreview {
			t.Helper()
			raw := request(t, http.MethodPost, target+"/deployment:preview", token, body, http.StatusOK)
			require.JSONEq(t, raw, mcpStructuredResult(t, call(token, "preview_deployment_targets", args(body), http.StatusOK)))
			require.NotContains(t, raw, "submitted-specialization-v2")
			var result api.PipelineDeploymentPreview
			require.NoError(t, json.Unmarshal([]byte(raw), &result))
			return result
		}
		reviewed := review(writer, newResolution, modern)
		var deployment api.PipelineDeployment
		require.NoError(t, json.Unmarshal([]byte(request(t, http.MethodPost, target+":deploy", writer, withPreview(newResolution, reviewed), http.StatusOK)), &deployment))
		require.NotNil(t, deployment.CurrentResolutionDigest)
		retained := *deployment.CurrentResolutionDigest
		rollback := fmt.Sprintf(`{"spec_hash":%q,"resolution_digest":%q}`, specializedHash, retained)
		reviewed = review(machine, rollback, legacy)
		result := mcpStructuredResult(t, legacy(machine, confirmTool, args(withPreview(rollback, reviewed)), http.StatusOK))
		require.NoError(t, json.Unmarshal([]byte(result), &deployment))
		require.NotNil(t, deployment.CurrentResolutionDigest)
		require.NotEqual(t, retained, *deployment.CurrentResolutionDigest)

		var materialization []byte
		require.NoError(t, db.QueryRow(t.Context(), `SELECT materialization FROM pipeline_deployment_resolutions WHERE project_environment_id=2160 AND digest=$1`, retained).Scan(&materialization))
		plan, err := deploymentplan.Read(materialization, retained)
		require.NoError(t, err)
		require.NotEqual(t, plan.TemplateDigest, plan.CompiledDigest)
		plan.ResolutionInputs["KIND"] = odcs.ResolutionValue{Value: "integer", Revision: "changed"}
		materialization, changed, err := deploymentplan.Encode(*plan)
		require.NoError(t, err)
		_, err = db.Exec(t.Context(), `INSERT INTO pipeline_deployment_resolutions(project_id,project_environment_id,pipeline_slug,compiled_digest,digest,materialization)
VALUES (11,2160,'catalog',$1,$2,$3)`, plan.TemplateDigest, changed, materialization)
		require.NoError(t, err)
		badRollback := fmt.Sprintf(`{"spec_hash":%q,"resolution_digest":%q}`, specializedHash, changed)
		requireMCPErrorCode(t, modern(writer, "preview_deployment_targets", args(badRollback), http.StatusOK), "PIPELINE_DEPLOYMENT_TARGET_FORBIDDEN")
	})
	var runs int
	require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM pipeline_runs WHERE project_environment_id=2160`).Scan(&runs))
	require.Zero(t, runs)
}
