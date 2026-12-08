package e2e

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"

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
	protection := fmt.Sprintf(`"protected_environment_confirmation":"reviewed-compiled-qa","preview_digest":%q,"expected_revision":%d`, prior.PreviewDigest, prior.DeploymentRevision)
	ineligible := fmt.Sprintf(`{"spec_hash":%q,"resolution_digest":%q}`, version, retained)
	request(t, http.MethodPost, target+"/deployment:preview", writer, ineligible, http.StatusForbidden)
	requireMCPErrorCode(t, modern(writer, previewTool, args(ineligible), http.StatusOK), "PIPELINE_DEPLOYMENT_TARGET_FORBIDDEN")
	requireMCPErrorCode(t, legacy(machine, confirmTool, args(fmt.Sprintf(`{"spec_hash":%q,"resolution_digest":%q,%s}`, version, retained, protection)),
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
