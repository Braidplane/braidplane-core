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

	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres/compiledplans"
	"github.com/Braidplane/braidplane-core/postgres/deploymentresolutions"
)

func checkRetainedCompletionPin(t *testing.T, db *pgxpool.Pool, writer, machine, path, activeCompletion string,
	authored []byte, currentHash, currentDigest string, operations []contractplan.Operation,
	request func(*testing.T, string, string, string, string, int) string, modern, legacy triggerUpdateCall,
) {
	t.Helper()
	ctx := t.Context()
	const root = "retained-completion-upstream"
	exec := func(statement string, args ...any) {
		t.Helper()
		_, err := db.Exec(ctx, statement, args...)
		require.NoError(t, err)
	}

	older, err := pipelinespec.DecodeJSON(authored)
	require.NoError(t, err)
	older.Metadata.Name = "Retained catalog pipeline"
	retainedAuthored, err := json.Marshal(older)
	require.NoError(t, err)
	compiled, template, err := contractplan.Compile(contractplan.Input{
		Source:   contractplan.Source{Commit: strings.Repeat("b", 40), Path: "pipelines/catalog.json"},
		Authored: retainedAuthored, Operations: operations,
	})
	require.NoError(t, err)
	parsed, err := contractplan.Read(compiled, template)
	require.NoError(t, err)
	pipeline, err := parsed.RuntimePipeline()
	require.NoError(t, err)
	retainedHash := parsed.AuthoredSpecHash
	require.NotEqual(t, currentHash, retainedHash)
	exec(`INSERT INTO pipeline_versions (project_id,pipeline_slug,spec_jsonb,spec_hash)
        VALUES (11,'catalog',$1,$2),(11,'upstream','{}','retained-completion-fixture-upstream')`, retainedAuthored, retainedHash)
	t.Cleanup(func() {
		cleanup := context.WithoutCancel(ctx)
		_, err := db.Exec(cleanup, `DELETE FROM pipeline_completion_snapshots WHERE project_environment_id=71 AND root_run_slug='retained-completion-upstream';
DELETE FROM pipeline_run_logical_closures WHERE project_environment_id=71 AND root_run_slug='retained-completion-upstream';
DELETE FROM pipeline_runs WHERE project_environment_id=71 AND run_slug='retained-completion-upstream';
DELETE FROM authorization_scoped_grants WHERE role_id=3981 AND target_kind='pipeline_triggers'
  AND target_id IN (SELECT id FROM pipeline_triggers WHERE project_environment_id=71 AND slug LIKE 'retained-pin-%');
DELETE FROM pipeline_triggers WHERE project_environment_id=71 AND slug LIKE 'retained-pin-%';`)
		require.NoError(t, err)
		_, err = db.Exec(cleanup, `DELETE FROM pipeline_deployment_resolutions WHERE project_environment_id=71 AND pipeline_slug='catalog' AND compiled_digest=$1`, template)
		require.NoError(t, err)
		_, err = db.Exec(cleanup, `DELETE FROM pipeline_compiled_plans WHERE project_id=11 AND pipeline_slug='catalog' AND digest=$1`, template)
		require.NoError(t, err)
		_, err = db.Exec(cleanup, `DELETE FROM pipeline_versions WHERE project_id=11 AND (pipeline_slug,spec_hash) IN
 (('catalog',$1),('upstream','retained-completion-fixture-upstream'))`, retainedHash)
		require.NoError(t, err)
	})

	pinned := strings.Replace(activeCompletion, `"mode":"latest_deployed"`, fmt.Sprintf(`"mode":"pinned","pinned_version_hash":%q`, retainedHash), 1)
	withSlug := func(slug string) string {
		return fmt.Sprintf(`{"slug":%q,%s`, slug, strings.TrimPrefix(pinned, "{"))
	}
	createArgs := func(slug string) string {
		return fmt.Sprintf(`{"path":{"project_slug":"visible","environment_slug":"catalog-qa"},"body":%s}`, withSlug(slug))
	}
	assertRefused := func() {
		t.Helper()
		require.Contains(t, request(t, http.MethodPost, path, writer, withSlug("retained-pin-refused"), http.StatusForbidden),
			"DELEGATED_TRIGGER_ACTIVATION_UNAVAILABLE")
		requireMCPErrorCode(t, modern(writer, "create_pipeline_trigger", createArgs("retained-pin-refused"), http.StatusOK),
			"DELEGATED_TRIGGER_ACTIVATION_UNAVAILABLE")
	}
	assertRefused()

	_, err = compiledplans.NewRepository().Create(ctx, db, "first", "visible", compiledplans.CreateParams{
		PipelineSlug: "catalog", Digest: template, AuthoredSpecHash: retainedHash,
		FormatVersion: contractplan.FormatVersion, Materialization: compiled,
	})
	require.NoError(t, err)
	saveResolution := func(environment, bindingRevision string) string {
		t.Helper()
		plan, digest, err := deploymentplan.Encode(deploymentplan.Plan{
			Organization: "first", Project: "visible", Environment: slug.Slug(environment), Pipeline: pipeline,
			TemplateDigest: template, CompiledDigest: template, CompiledPlan: compiled,
			Targets: []deploymentplan.Target{{
				Step: "read-orders", Role: "query", Reference: "warehouse", DataSource: "warehouse",
				ConfigDigest: "sha256:" + strings.Repeat("b", 64), BindingRevision: bindingRevision,
			}},
		})
		require.NoError(t, err)
		_, err = deploymentresolutions.NewRepository().Create(ctx, db, "first", "visible", "catalog-qa", "catalog", template, digest, plan)
		require.NoError(t, err)
		return digest
	}
	saveResolution("other-environment", "foreign-plan")
	assertRefused()

	saveResolution("catalog-qa", "earlier")
	retainedDigest := saveResolution("catalog-qa", "retained")
	require.NotEqual(t, currentDigest, retainedDigest)

	created := mcpStructuredResult(t, modern(writer, "create_pipeline_trigger", createArgs("retained-pin-mcp"), http.StatusOK))
	require.Contains(t, created, retainedHash)
	require.Contains(t, created, `"enabled":true`)
	require.Contains(t, request(t, http.MethodPost, path, writer, withSlug("retained-pin-rest"), http.StatusCreated), retainedHash)
	exec(`INSERT INTO authorization_scoped_grants (organization_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10,15,3981,'resource','pipeline_triggers',id FROM pipeline_triggers WHERE project_environment_id=71 AND slug='retained-pin-mcp'`)
	updateArgs := fmt.Sprintf(`{"path":{"project_slug":"visible","environment_slug":"catalog-qa","pipeline_trigger_slug":"retained-pin-mcp"},"body":%s}`, pinned)
	updated := mcpStructuredResult(t, legacy(machine, "update_pipeline_trigger", updateArgs, http.StatusOK))
	require.Contains(t, updated, retainedHash)
	require.Contains(t, updated, `"enabled":true`)

	var exactOrigin bool
	require.NoError(t, db.QueryRow(ctx, `SELECT EXISTS (
SELECT 1 FROM pipeline_trigger_delegations d
JOIN pipeline_triggers t ON (t.id,t.revision)=(d.pipeline_trigger_id,d.trigger_revision)
JOIN mcp_oauth_grants g ON (g.issuer,g.audience,g.machine_client_id)=(d.issuer,d.audience,d.machine_client_id)
JOIN mcp_oauth_credentials c ON c.grant_id=g.grant_id
WHERE t.project_environment_id=71 AND t.slug='retained-pin-mcp' AND c.credential_hash=$1
AND d.operation='updatePipelineTrigger' AND d.pinned_resolution_digest IS NULL)`, oauthflow.HashState(machine)).Scan(&exactOrigin))
	require.True(t, exactOrigin)

	exec(`INSERT INTO pipeline_runs(project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,
    api_version,pipeline_slug,run_slug,source_environment_slug,status,duration_ms,step_slug,timeline)
SELECT project_id,71,id,spec_hash,'v1','upstream',$1,'catalog-qa','succeeded',0,'','{}'
FROM pipeline_versions WHERE project_id=11 AND pipeline_slug='upstream' AND spec_hash='retained-completion-fixture-upstream'`, root)
	exec(`INSERT INTO pipeline_run_logical_closures(organization_id,project_environment_id,root_run_slug,
    final_attempt_run_slug,status,decision_reason) VALUES(10,71,$1,$1,'succeeded','succeeded')`, root)
	var state, selectedVersion, selectedDigest string
	require.NoError(t, db.QueryRow(ctx, `SELECT state,selected_version_hash,selected_resolution_digest
FROM pipeline_completion_snapshots WHERE project_environment_id=71 AND root_run_slug=$1 AND trigger_slug='retained-pin-mcp'`, root).
		Scan(&state, &selectedVersion, &selectedDigest))
	require.Equal(t, "pending", state)
	require.Equal(t, retainedHash, selectedVersion)
	require.Equal(t, retainedDigest, selectedDigest)
}
