package e2e

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
)

func checkReviewedRetainedRollback(t *testing.T, db *pgxpool.Pool, writer, machine, target string, args func(string) string,
	prior api.PipelineDeploymentPreview, version, compiled, retained string,
	request func(*testing.T, string, string, string, string, int) string, modern, legacy mcpFixtureCall,
) {
	t.Helper()
	const previewTool = "preview_deployment_targets"
	const confirmTool = "confirm_pipeline_deployment"
	var storedRuntime []byte
	require.NoError(t, db.QueryRow(t.Context(), `SELECT materialization FROM pipeline_deployment_resolutions
WHERE project_environment_id=2160 AND digest=$1`, retained).Scan(&storedRuntime))
	runtimePlan, err := deploymentplan.Read(storedRuntime, retained)
	require.NoError(t, err)
	require.Len(t, runtimePlan.Inputs, 1)
	require.NotEmpty(t, runtimePlan.Inputs[0].AuthorityDigest)
	runtimePlan.Inputs[0].AuthorityDigest = ""
	historical, historicalDigest, err := deploymentplan.Encode(*runtimePlan)
	require.NoError(t, err)
	_, err = db.Exec(t.Context(), `INSERT INTO pipeline_deployment_resolutions(project_id,project_environment_id,pipeline_slug,compiled_digest,digest,materialization)
VALUES (11,2160,'catalog',$1,$2,$3)`, compiled, historicalDigest, historical)
	require.NoError(t, err)
	protection := fmt.Sprintf(`"protected_environment_confirmation":"reviewed-compiled-qa","preview_digest":%q,"expected_revision":%d`, prior.PreviewDigest, prior.DeploymentRevision)
	ineligible := fmt.Sprintf(`{"spec_hash":%q,"resolution_digest":%q}`, version, historicalDigest)
	request(t, http.MethodPost, target+"/deployment:preview", writer, ineligible, http.StatusForbidden)
	requireMCPErrorCode(t, modern(writer, previewTool, args(ineligible), http.StatusOK), "PIPELINE_DEPLOYMENT_TARGET_FORBIDDEN")
	requireMCPErrorCode(t, legacy(machine, confirmTool, args(fmt.Sprintf(`{"spec_hash":%q,"resolution_digest":%q,%s}`, version, historicalDigest, protection)),
		http.StatusOK), "PIPELINE_DEPLOYMENT_TARGET_FORBIDDEN")

	var stored []byte
	require.NoError(t, db.QueryRow(t.Context(), `SELECT spec_jsonb FROM pipeline_versions WHERE id=201`).Scan(&stored))
	pipeline, err := pipelinespec.Load("compiled-rollback.json", stored)
	require.NoError(t, err)
	pipeline.Steps[0].Query.Parameters = nil
	canonical, err := json.Marshal(pipeline)
	require.NoError(t, err)
	eligibleVersion := fmt.Sprintf("%x", sha256.Sum256(canonical))
	_, err = db.Exec(t.Context(), `INSERT INTO pipeline_versions (id,project_id,pipeline_slug,spec_jsonb,spec_hash,git_commit_sha,source_path)
VALUES (2161,11,'catalog',$1,$2,repeat('f',40),'pipelines/compiled-rollback.json')`, canonical, eligibleVersion)
	require.NoError(t, err)
	compilePath := "/organizations/first/projects/visible/pipelines/catalog/versions/" + eligibleVersion + "/compiled-plans?environment_slug=reviewed-compiled-qa"
	var eligible api.PipelineCompiledPlan
	require.NoError(t, json.Unmarshal([]byte(request(t, http.MethodPost, compilePath, writer, "", http.StatusOK)), &eligible))
	require.NotEmpty(t, eligible.Digest)

	selectBody := func(version, field, digest string) string {
		return fmt.Sprintf(`{"spec_hash":%q,%q:%q}`, version, field, digest)
	}
	withPreview := func(body string, preview api.PipelineDeploymentPreview) string {
		return fmt.Sprintf(`%s,"protected_environment_confirmation":"reviewed-compiled-qa","preview_digest":%q,"expected_revision":%d}`,
			body[:len(body)-1], preview.PreviewDigest, preview.DeploymentRevision)
	}
	parsePreview := func(raw string) api.PipelineDeploymentPreview {
		t.Helper()
		var value api.PipelineDeploymentPreview
		require.NoError(t, json.Unmarshal([]byte(raw), &value))
		require.NotEmpty(t, value.PreviewDigest)
		require.NotContains(t, raw, "synthetic-private")
		return value
	}
	deploy := func(body string) api.PipelineDeployment {
		t.Helper()
		preview := parsePreview(request(t, http.MethodPost, target+"/deployment:preview", writer, body, http.StatusOK))
		raw := request(t, http.MethodPost, target+":deploy", writer, withPreview(body, preview), http.StatusOK)
		var value api.PipelineDeployment
		require.NoError(t, json.Unmarshal([]byte(raw), &value))
		require.NotNil(t, value.CurrentResolutionDigest)
		return value
	}
	runtimeRollback := selectBody(version, "resolution_digest", retained)
	require.JSONEq(t, request(t, http.MethodPost, target+"/deployment:preview", writer, runtimeRollback, http.StatusOK),
		mcpStructuredResult(t, modern(writer, previewTool, args(runtimeRollback), http.StatusOK)))
	runtimeReview := parsePreview(mcpStructuredResult(t, legacy(machine, previewTool, args(runtimeRollback), http.StatusOK)))
	historicalRollback := fmt.Sprintf(`{"spec_hash":%q,"resolution_digest":%q,"refresh_runtime_input_authority":true}`, version, historicalDigest)
	historicalReview := parsePreview(mcpStructuredResult(t, legacy(machine, previewTool, args(historicalRollback), http.StatusOK)))
	requireMCPErrorCode(t, legacy(machine, confirmTool, args(withPreview(ineligible, historicalReview)), http.StatusOK), "PIPELINE_DEPLOYMENT_TARGET_FORBIDDEN")
	var savedRevision time.Time
	require.NoError(t, db.QueryRow(t.Context(), `SELECT updated_at FROM runtime_variable_definitions WHERE organization_id=10 AND key='COMPILE_LABEL'`).Scan(&savedRevision))
	restoreRevision := func() {
		_, err := db.Exec(context.WithoutCancel(t.Context()), `UPDATE runtime_variable_definitions SET updated_at=$1 WHERE organization_id=10 AND key='COMPILE_LABEL'`, savedRevision)
		require.NoError(t, err)
	}
	t.Cleanup(restoreRevision)
	_, err = db.Exec(t.Context(), `UPDATE runtime_variable_definitions SET updated_at=updated_at+interval '1 second' WHERE organization_id=10 AND key='COMPILE_LABEL'`)
	require.NoError(t, err)
	requireMCPErrorCode(t, legacy(machine, confirmTool, args(withPreview(runtimeRollback, runtimeReview)), http.StatusOK), "PIPELINE_DEPLOYMENT_PREVIEW_STALE")
	requireMCPErrorCode(t, legacy(machine, confirmTool, args(withPreview(historicalRollback, historicalReview)), http.StatusOK), "PIPELINE_DEPLOYMENT_PREVIEW_STALE")
	restoreRevision()
	restoreGrant := func() {
		_, err := db.Exec(context.WithoutCancel(t.Context()), `INSERT INTO authorization_scoped_grants (organization_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10,15,205,'resource','runtime_variable_definitions',authorization_id FROM runtime_variable_definitions WHERE organization_id=10 AND key='COMPILE_LABEL' ON CONFLICT DO NOTHING`)
		require.NoError(t, err)
	}
	t.Cleanup(restoreGrant)
	_, err = db.Exec(t.Context(), `DELETE FROM authorization_scoped_grants WHERE role_id=205 AND api_key_id=15 AND target_kind='runtime_variable_definitions'`)
	require.NoError(t, err)
	requireMCPErrorCode(t, legacy(machine, confirmTool, args(withPreview(runtimeRollback, runtimeReview)), http.StatusOK), "AUTH_FORBIDDEN")
	requireMCPErrorCode(t, legacy(machine, confirmTool, args(withPreview(historicalRollback, historicalReview)), http.StatusOK), "AUTH_FORBIDDEN")
	restoreGrant()

	var overrideID int64
	require.NoError(t, db.QueryRow(t.Context(), `INSERT INTO environment_runtime_variables (organization_id,environment_id,key,value_type,value_text,updated_at)
SELECT 10,2160,key,value_type,default_value,updated_at FROM runtime_variable_definitions WHERE organization_id=10 AND key='COMPILE_LABEL' RETURNING id`).Scan(&overrideID))
	removeOverride := func() {
		_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM authorization_scoped_grants WHERE role_id=205 AND api_key_id=15 AND target_kind='environment_runtime_variables' AND target_id=$1`, overrideID)
		require.NoError(t, err)
		_, err = db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM environment_runtime_variables WHERE id=$1`, overrideID)
		require.NoError(t, err)
	}
	t.Cleanup(removeOverride)
	_, err = db.Exec(t.Context(), `INSERT INTO authorization_scoped_grants (organization_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,15,205,'resource','environment_runtime_variables',$1)`, overrideID)
	require.NoError(t, err)
	requireMCPErrorCode(t, legacy(machine, confirmTool, args(withPreview(runtimeRollback, runtimeReview)), http.StatusOK), "PIPELINE_DEPLOYMENT_PREVIEW_STALE")
	requireMCPErrorCode(t, legacy(machine, confirmTool, args(withPreview(historicalRollback, historicalReview)), http.StatusOK), "PIPELINE_DEPLOYMENT_PREVIEW_STALE")
	removeOverride()
	var runtimeRestored api.PipelineDeployment
	result := mcpStructuredResult(t, legacy(machine, confirmTool, args(withPreview(runtimeRollback, runtimeReview)), http.StatusOK))
	require.NoError(t, json.Unmarshal([]byte(result), &runtimeRestored))
	require.NotNil(t, runtimeRestored.CurrentResolutionDigest)
	require.NotEqual(t, retained, *runtimeRestored.CurrentResolutionDigest)

	for _, client := range []struct {
		token string
		call  mcpFixtureCall
	}{{writer, modern}, {machine, legacy}} {
		raw := request(t, http.MethodPost, target+"/deployment:preview", client.token, historicalRollback, http.StatusOK)
		require.JSONEq(t, raw, mcpStructuredResult(t, client.call(client.token, previewTool, args(historicalRollback), http.StatusOK)))
		review := parsePreview(raw)
		raw = mcpStructuredResult(t, client.call(client.token, confirmTool, args(withPreview(historicalRollback, review)), http.StatusOK))
		require.NoError(t, json.Unmarshal([]byte(raw), &runtimeRestored))
		require.NotNil(t, runtimeRestored.CurrentResolutionDigest)
	}
	historicalDeployment := deploy(historicalRollback)
	require.Equal(t, *runtimeRestored.CurrentResolutionDigest, *historicalDeployment.CurrentResolutionDigest)
	var newMaterialization, unchangedHistory []byte
	require.NoError(t, db.QueryRow(t.Context(), `SELECT materialization FROM pipeline_deployment_resolutions
WHERE project_environment_id=2160 AND digest=$1`, *historicalDeployment.CurrentResolutionDigest).Scan(&newMaterialization))
	refreshed, err := deploymentplan.Read(newMaterialization, *historicalDeployment.CurrentResolutionDigest)
	require.NoError(t, err)
	require.Len(t, refreshed.Inputs, 1)
	require.NotEmpty(t, refreshed.Inputs[0].AuthorityDigest)
	require.Equal(t, historicalDigest, refreshed.RevalidatedFrom)
	require.NoError(t, db.QueryRow(t.Context(), `SELECT materialization FROM pipeline_deployment_resolutions
WHERE project_environment_id=2160 AND digest=$1`, historicalDigest).Scan(&unchangedHistory))
	require.Equal(t, historical, unchangedHistory)

	t.Run("creates a fresh resolution when historical runtime inputs change", func(t *testing.T) {
		const changed, latest = "synthetic-private-changed", "synthetic-private-latest"
		setValue := func(ctx context.Context, value string, revision time.Time) {
			t.Helper()
			_, err := db.Exec(ctx, `UPDATE runtime_variable_definitions SET default_value=$1,updated_at=$2
WHERE organization_id=10 AND key='COMPILE_LABEL'`, value, revision)
			require.NoError(t, err)
		}
		t.Cleanup(func() { setValue(context.WithoutCancel(t.Context()), runtimePlan.Inputs[0].Value, savedRevision) })
		newRevision := savedRevision.Add(2 * time.Second)
		setValue(t.Context(), changed, newRevision)
		request(t, http.MethodPost, target+"/deployment:preview", writer, historicalRollback, http.StatusBadRequest)
		fresh := fmt.Sprintf(`{"spec_hash":%q,"resolution_digest":%q,"resolve_current_runtime_inputs":true}`, version, historicalDigest)
		initial := parsePreview(mcpStructuredResult(t, modern(writer, previewTool, args(fresh), http.StatusOK)))
		setValue(t.Context(), latest, newRevision)
		requireMCPErrorCode(t, modern(writer, confirmTool, args(withPreview(fresh, initial)), http.StatusOK), "PIPELINE_DEPLOYMENT_PREVIEW_STALE")
		_, err := db.Exec(t.Context(), `DELETE FROM authorization_scoped_grants WHERE role_id=205 AND api_key_id=15 AND target_kind='runtime_variable_definitions'`)
		require.NoError(t, err)
		requireMCPErrorCode(t, legacy(machine, previewTool, args(fresh), http.StatusOK), "AUTH_FORBIDDEN")
		restoreGrant()
		for _, client := range []struct {
			token string
			call  mcpFixtureCall
		}{{writer, nil}, {writer, modern}, {machine, legacy}} {
			restPreview := request(t, http.MethodPost, target+"/deployment:preview", client.token, fresh, http.StatusOK)
			review := parsePreview(restPreview)
			body := withPreview(fresh, review)
			var raw string
			if client.call == nil {
				raw = request(t, http.MethodPost, target+":deploy", client.token, body, http.StatusOK)
			} else {
				require.JSONEq(t, restPreview, mcpStructuredResult(t, client.call(client.token, previewTool, args(fresh), http.StatusOK)))
				raw = mcpStructuredResult(t, client.call(client.token, confirmTool, args(body), http.StatusOK))
			}
			require.NotContains(t, raw, "synthetic-private")
			var deployment api.PipelineDeployment
			require.NoError(t, json.Unmarshal([]byte(raw), &deployment))
			require.NotNil(t, deployment.CurrentResolutionDigest)
			require.NotEqual(t, historicalDigest, *deployment.CurrentResolutionDigest)
			var saved []byte
			require.NoError(t, db.QueryRow(t.Context(), `SELECT materialization FROM pipeline_deployment_resolutions
WHERE project_environment_id=2160 AND digest=$1`, *deployment.CurrentResolutionDigest).Scan(&saved))
			plan, err := deploymentplan.Read(saved, *deployment.CurrentResolutionDigest)
			require.NoError(t, err)
			require.Equal(t, compiled, plan.TemplateDigest)
			require.Empty(t, plan.RevalidatedFrom)
			require.Equal(t, latest, plan.Inputs[0].Value)
		}
		var original []byte
		require.NoError(t, db.QueryRow(t.Context(), `SELECT materialization FROM pipeline_deployment_resolutions
WHERE project_environment_id=2160 AND digest=$1`, historicalDigest).Scan(&original))
		require.Equal(t, historical, original)
	})

	first := deploy(selectBody(eligibleVersion, "compiled_plan_digest", eligible.Digest))
	require.Equal(t, eligibleVersion, first.CurrentVersionSpecHash)
	deploy(selectBody(version, "compiled_plan_digest", compiled))
	selectRollback := selectBody(eligibleVersion, "resolution_digest", *first.CurrentResolutionDigest)
	preview := parsePreview(request(t, http.MethodPost, target+"/deployment:preview", writer, selectRollback, http.StatusOK))
	require.Equal(t, preview, parsePreview(mcpStructuredResult(t, modern(writer, previewTool, args(selectRollback), http.StatusOK))))
	require.Equal(t, eligibleVersion, preview.CandidateSpecHash)

	raw := mcpStructuredResult(t, modern(writer, confirmTool, args(withPreview(selectRollback, preview)), http.StatusOK))
	var rolled api.PipelineDeployment
	require.NoError(t, json.Unmarshal([]byte(raw), &rolled))
	require.Equal(t, eligibleVersion, rolled.CurrentVersionSpecHash)
	require.NotNil(t, rolled.CurrentResolutionDigest)
	require.NotEqual(t, *first.CurrentResolutionDigest, *rolled.CurrentResolutionDigest)
	require.NoError(t, db.QueryRow(t.Context(), `SELECT materialization FROM pipeline_deployment_resolutions
WHERE project_environment_id=2160 AND digest=$1`, *rolled.CurrentResolutionDigest).Scan(&stored))
	materialization, err := deploymentplan.Read(stored, *rolled.CurrentResolutionDigest)
	require.NoError(t, err)
	require.Equal(t, *first.CurrentResolutionDigest, materialization.RevalidatedFrom)

	legacyPreview := parsePreview(mcpStructuredResult(t, legacy(machine, previewTool, args(selectRollback), http.StatusOK)))
	raw = mcpStructuredResult(t, legacy(machine, confirmTool, args(withPreview(selectRollback, legacyPreview)), http.StatusOK))
	require.NoError(t, json.Unmarshal([]byte(raw), &rolled))
	require.Equal(t, eligibleVersion, rolled.CurrentVersionSpecHash)
	require.Equal(t, api.EventActorType("api_key"), rolled.DeployedByActorType)

	legacyPreview = parsePreview(mcpStructuredResult(t, legacy(machine, previewTool, args(selectRollback), http.StatusOK)))
	_, err = db.Exec(t.Context(), `UPDATE data_source_bindings SET updated_at=updated_at+interval '1 second' WHERE id=2160`)
	require.NoError(t, err)
	requireMCPErrorCode(t, legacy(machine, confirmTool, args(withPreview(selectRollback, legacyPreview)), http.StatusOK), "PIPELINE_DEPLOYMENT_PREVIEW_STALE")
	var revision int64
	require.NoError(t, db.QueryRow(t.Context(), `SELECT revision FROM pipeline_deployments WHERE project_environment_id=2160`).Scan(&revision))
	require.Equal(t, rolled.Revision, revision)
}
