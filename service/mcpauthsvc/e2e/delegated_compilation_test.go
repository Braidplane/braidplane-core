package e2e

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/compiledplans"
	"github.com/Braidplane/braidplane-core/postgres/odcscontracts"
	"github.com/Braidplane/braidplane-core/postgres/projects"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	"github.com/Braidplane/braidplane-core/service/odcscontractsvc"
	"github.com/Braidplane/braidplane-core/service/proofreceiptsvc"
	transport "github.com/Braidplane/braidplane-core/transport/http"
)

func checkDelegatedCompilation(t *testing.T, db *pgxpool.Pool, bindingService proofreceiptsvc.BindingResolver, readOnly, writer, machine, native string, request func(*testing.T, string, string, string, string, int) string, server *transport.Server, tokens *mcpauthsvc.TokenService, admission *observedAdmission) {
	t.Helper()
	const authored = `{"metadata":{"slug":"catalog","name":"Synthetic compilation"},"steps":[{"kind":"query","slug":"compile-read","query":{"data_source_ref":"compile-ref","operation_type":"sql","operation_ref":"fetch-orders","parameters":{"label":"{{runtime.env.COMPILE_LABEL}}"},"output_contract_ref":{"contract_slug":"compile-contract","revision_slug":"v1","schema_object_id":"row","representation":"rows"}}}]}`
	pipeline, err := pipelinespec.Load("compile.json", []byte(authored))
	require.NoError(t, err)
	canonical, err := json.Marshal(pipeline)
	require.NoError(t, err)
	hash := fmt.Sprintf("%x", sha256.Sum256(canonical))
	path := "/organizations/first/projects/visible/pipelines/catalog/versions/" + hash + "/compiled-plans?environment_slug=catalog-qa"
	const tool = "compile_pipeline_version"
	args := fmt.Sprintf(`{"path":{"project_slug":"visible","pipeline_slug":"catalog","spec_hash":%q},"query":{"environment_slug":"catalog-qa"}}`, hash)
	modern := newMCPFixtureCall(t, server, tokens)
	legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
	exec := func(t *testing.T, statement string, args ...any) {
		t.Helper()
		_, err := db.Exec(t.Context(), statement, args...)
		require.NoError(t, err)
	}
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(t.Context()), `
DELETE FROM authorization_scoped_grants WHERE role_id BETWEEN 201 AND 205;
DELETE FROM roles WHERE id BETWEEN 201 AND 205;
DELETE FROM environment_runtime_variables WHERE id=201;
DELETE FROM runtime_variable_definitions WHERE organization_id=10 AND key='COMPILE_LABEL';
DELETE FROM data_source_bindings WHERE id=201;
DELETE FROM data_source_refs WHERE id=201;
DELETE FROM pipeline_compiled_plans WHERE project_id=11 AND authored_spec_hash=(SELECT spec_hash FROM pipeline_versions WHERE id=201);
DELETE FROM pipeline_versions WHERE id IN (201,202);
DELETE FROM odcs_contracts WHERE project_id=11 AND slug='compile-contract';
`)
		require.NoError(t, err)
	})
	catalog := odcscontractsvc.New(postgres.NewTransactionManager(db), odcscontracts.NewRepository(), projects.NewRepository(), compiledplans.NewRepository())
	_, err = catalog.CreateContract(t.Context(), "first", "visible", model.NewODCSContract{Slug: "compile-contract", Name: "Compile contract", ODCSID: "compile-contract"})
	require.NoError(t, err)
	revision, err := catalog.CreateRevision(t.Context(), "first", "visible", "compile-contract", "v1", json.RawMessage(
		`{"apiVersion":"v3.2.0","kind":"DataContract","id":"compile-contract","version":"1","schema":[{"id":"row","name":"Orders","properties":[{"id":"id","name":"id","logicalType":"integer","required":true}]}]}`))
	require.NoError(t, err)
	exec(t, `INSERT INTO pipeline_versions (id,project_id,pipeline_slug,spec_jsonb,spec_hash,git_commit_sha,source_path)
VALUES (201,11,'catalog',$1,$2,repeat('b',40),'pipelines/compile.json')`, canonical, hash)
	pipeline.Steps[0].Query.OutputContractRef = nil
	flat, err := json.Marshal(pipeline)
	require.NoError(t, err)
	flatHash := fmt.Sprintf("%x", sha256.Sum256(flat))
	exec(t, `INSERT INTO pipeline_versions (id,project_id,pipeline_slug,spec_jsonb,spec_hash)
VALUES (202,11,'catalog',$1,$2)`, flat, flatHash)
	exec(t, `
INSERT INTO data_source_refs (id,pipeline_spec_id,slug,name,data_source_type,required_capabilities)
VALUES (201,71,'compile-ref','Compile source','postgres',ARRAY['pipeline_source']);
INSERT INTO data_source_bindings (id,organization_id,project_id,pipeline_spec_id,project_environment_id,data_source_ref_id,data_source_id)
VALUES (201,10,11,71,71,201,107);
INSERT INTO runtime_variable_definitions (organization_id,key,value_type,default_value)
VALUES (10,'COMPILE_LABEL','text','synthetic-private-default');
INSERT INTO environment_runtime_variables (id,organization_id,environment_id,key,value_type,value_text)
VALUES (201,10,71,'COMPILE_LABEL','text','synthetic-private-runtime');
INSERT INTO roles (id,organization_id,name,slug) VALUES
    (201,10,'Compile environment reader','compile-environment-reader'),(202,10,'Compile source reader','compile-source-reader'),
    (203,10,'Compile operation reader','compile-operation-reader'),(204,10,'Compile contract reader','compile-contract-reader'),
    (205,10,'Compile runtime variable reader','compile-runtime-reader');
INSERT INTO permissions (resource,action) VALUES ('environments','read'),('datasources','read'),('queries','read'),('projects','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 201,id FROM permissions WHERE (resource,action)=('environments','read')
UNION ALL SELECT 202,id FROM permissions WHERE (resource,action)=('datasources','read')
UNION ALL SELECT 203,id FROM permissions WHERE (resource,action)=('queries','read')
UNION ALL SELECT 204,id FROM permissions WHERE (resource,action)=('projects','read')
UNION ALL SELECT 205,id FROM permissions WHERE (resource,action)=('environments','read');
`)
	planCount := func(want int) {
		t.Helper()
		var count int
		require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM pipeline_compiled_plans WHERE project_id=11 AND authored_spec_hash=$1`, hash).Scan(&count))
		require.Equal(t, want, count)
	}
	grants := []struct {
		role            int
		kind, statement string
	}{
		{201, "project_environments", `VALUES (10,19,NULL,201,'resource','project_environments',71),(10,NULL,15,201,'resource','project_environments',71)`},
		{205, "runtime_variable_definitions", `SELECT 10,p.member,p.key,205,'resource','runtime_variable_definitions',d.authorization_id
		  FROM runtime_variable_definitions d CROSS JOIN (VALUES (19,NULL::bigint),(NULL::integer,15)) p(member,key)
		  WHERE d.organization_id=10 AND d.key='COMPILE_LABEL'`},
		{205, "environment_runtime_variables", `VALUES (10,19,NULL,205,'resource','environment_runtime_variables',201),(10,NULL,15,205,'resource','environment_runtime_variables',201)`},
		{202, "data_source_bindings", `VALUES (10,19,NULL,202,'resource','data_source_bindings',201),(10,NULL,15,202,'resource','data_source_bindings',201)`},
		{202, "datasources", `VALUES (10,19,NULL,202,'resource','datasources',107),(10,NULL,15,202,'resource','datasources',107)`},
		{204, "contracts", `SELECT 10,p.member,p.key,204,'resource','contracts',c.id
		  FROM odcs_contracts c CROSS JOIN (VALUES (19,NULL::bigint),(NULL::integer,15)) p(member,key)
		  WHERE c.project_id=11 AND c.slug='compile-contract'`},
		{203, "queries", `VALUES (10,19,NULL,203,'resource','queries',104),(10,NULL,15,203,'resource','queries',104)`},
	}
	const grantSQL = `INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id) `
	for _, grant := range grants {
		exec(t, grantSQL+grant.statement)
	}
	for _, grant := range grants {
		exec(t, `DELETE FROM authorization_scoped_grants WHERE role_id=$1 AND target_kind=$2`, grant.role, grant.kind)
		for _, token := range []string{writer, machine} {
			request(t, http.MethodPost, path, token, "", http.StatusForbidden)
		}
		requireMCPErrorCode(t, modern(writer, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
		requireMCPErrorCode(t, legacy(machine, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
		planCount(0)
		exec(t, grantSQL+grant.statement)
	}
	request(t, http.MethodPost, path, readOnly, "", http.StatusForbidden)
	requireMCPErrorCode(t, modern(readOnly, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
	requireMCPErrorCode(t, modern(writer, tool, strings.Replace(args, hash, hash[:12], 1), http.StatusOK), "VALIDATION_FAILED")
	duplicate := strings.TrimSuffix(args, "}") + `,"body":{"resource_scopes":[],"resource_scopes":[]}}`
	requireMCPErrorCode(t, modern(writer, tool, duplicate, http.StatusOK), "VALIDATION_FAILED")
	planCount(0)
	request(t, http.MethodPost, strings.Replace(path, "/first/", "/second/", 1), writer, "", http.StatusUnauthorized)
	request(t, http.MethodPost, strings.Replace(path, "catalog-qa", "catalog-staging", 1), machine, "", http.StatusForbidden)
	modernCompiled := mcpStructuredResult(t, modern(writer, tool, args, http.StatusOK))
	legacyArgs := strings.TrimSuffix(args, "}") + `,"body":{"resource_scopes":[]}}`
	legacyCompiled := mcpStructuredResult(t, legacy(machine, tool, legacyArgs, http.StatusOK))
	require.JSONEq(t, modernCompiled, legacyCompiled)
	var digest string
	for _, token := range []string{writer, machine, native} {
		raw := request(t, http.MethodPost, path, token, "", http.StatusOK)
		var summary api.PipelineCompiledPlan
		require.NoError(t, json.Unmarshal([]byte(raw), &summary))
		require.Equal(t, hash, summary.SpecHash)
		require.NotEmpty(t, summary.Digest)
		require.Len(t, summary.Pins, 1)
		require.Len(t, summary.Operations, 1)
		require.NotContains(t, raw, "SELECT 12345")
		require.NotContains(t, raw, "synthetic-private-runtime")
		require.JSONEq(t, fmt.Sprintf(`{"digest":%q,"spec_hash":%q}`, summary.Digest, hash), modernCompiled)
		if digest == "" {
			digest = summary.Digest
		}
		require.Equal(t, digest, summary.Digest)
	}
	planCount(1)
	t.Run("large projections return a bounded compilation receipt", func(t *testing.T) {
		var projections []string
		for i := range 5 {
			id := fmt.Sprintf("fixture-%d-%s", i, strings.Repeat("<", 3500))
			shape := `"representation":"json","root_shape":"object"`
			if i == 0 {
				shape = `"representation":"rows"`
			}
			projections = append(projections, fmt.Sprintf(`{"contract_slug":"compile-contract","revision_slug":"v1","schema_object_id":"row","digest":%q,"mapping":{"id":%q,%s,"types":["object","integer"],"physical":{"BIGINT":{"logical_type":"integer","kind":"integer","bits":6.4e1}}}}`, revision.Digest, id, shape))
		}
		body := `{"projection":{"inputs":[` + strings.Join(projections, ",") + `]}}`
		projectionArgs := func(body string) string { return strings.TrimSuffix(args, "}") + `,"body":` + body + `}` }
		requireMCPErrorCode(t, modern(writer, tool, projectionArgs(strings.ReplaceAll(body, `"bits":6.4e1`, `"bits":64.5`)), http.StatusOK), "VALIDATION_FAILED")
		planCount(1)
		modernReceipt := mcpStructuredResult(t, modern(writer, tool, projectionArgs(body), http.StatusOK))
		var receipt struct {
			Digest string `json:"digest"`
		}
		require.NoError(t, json.Unmarshal([]byte(modernReceipt), &receipt))
		require.NotEmpty(t, receipt.Digest)
		require.NotEqual(t, digest, receipt.Digest)
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(t.Context()), `DELETE FROM pipeline_compiled_plans WHERE project_id=11 AND digest=$1`, receipt.Digest)
			require.NoError(t, err)
		})
		planCount(2)
		legacyReceipt := mcpStructuredResult(t, legacy(machine, tool, projectionArgs(body), http.StatusOK))
		require.JSONEq(t, modernReceipt, legacyReceipt)
		large := request(t, http.MethodPost, path, writer, strings.ReplaceAll(body, `"bits":6.4e1`, `"bits":64`), http.StatusOK)
		require.Greater(t, len(large), 96*1024)
		var summary api.PipelineCompiledPlan
		require.NoError(t, json.Unmarshal([]byte(large), &summary))
		require.Len(t, *summary.Projections, len(projections))
		require.JSONEq(t, fmt.Sprintf(`{"digest":%q,"spec_hash":%q}`, summary.Digest, hash), modernReceipt)
		inspect := fmt.Sprintf(`{"path":{"project_slug":"visible","pipeline_slug":"catalog","digest":%q}}`, summary.Digest)
		inspected := mcpStructuredResult(t, modern(writer, "get_pipeline_compiled_plan", inspect, http.StatusOK))
		require.Contains(t, inspected, summary.Digest)
		planCount(2)
	})
	if !t.Run("deployment preview checks every resolved input without deploying", func(t *testing.T) {
		const path = "/organizations/first/projects/visible/environments/catalog-qa/pipelines/catalog/deployment:preview"
		flatRequest := fmt.Sprintf(`{"spec_hash":%q}`, flatHash)
		compiledRequest := fmt.Sprintf(`{"spec_hash":%q,"compiled_plan_digest":%q}`, hash, digest)
		rollbackRequest := fmt.Sprintf(`{"spec_hash":%q,"resolution_digest":%q}`, hash, digest)
		for _, token := range []string{readOnly, machine} {
			for _, body := range []string{flatRequest, compiledRequest} {
				raw := request(t, http.MethodPost, path, token, body, http.StatusOK)
				var preview api.PipelineDeploymentPreview
				require.NoError(t, json.Unmarshal([]byte(raw), &preview))
				require.NotEmpty(t, preview.PreviewDigest)
				require.Len(t, preview.CandidateTargets, 1)
				require.Equal(t, "binding-base", preview.CandidateTargets[0].DataSourceSlug)
				require.NotContains(t, raw, "first.example.test")
				require.NotContains(t, raw, "synthetic-private-runtime")
			}
			request(t, http.MethodPost, path, token, rollbackRequest, http.StatusForbidden)
			request(t, http.MethodPost, strings.Replace(path, "/first/", "/second/", 1), token, flatRequest, http.StatusUnauthorized)
			request(t, http.MethodPost, strings.Replace(path, "catalog-qa", "catalog-staging", 1), token, flatRequest, http.StatusForbidden)
		}
		t.Run("discover deployment comparison and target preview", func(t *testing.T) {
			checkMCPDeploymentDiscovery(t, server, tokens, readOnly, machine, flat, flatHash, false, request)
		})
		t.Run("discover preview for a first deployment", func(t *testing.T) {
			var deployment json.RawMessage
			require.NoError(t, db.QueryRow(t.Context(), `DELETE FROM pipeline_deployments WHERE id=71 RETURNING to_jsonb(pipeline_deployments)`).Scan(&deployment))
			t.Cleanup(func() {
				_, err := db.Exec(context.WithoutCancel(t.Context()), `INSERT INTO pipeline_deployments SELECT * FROM jsonb_populate_record(NULL::pipeline_deployments, $1)`, deployment)
				require.NoError(t, err)
			})
			checkMCPDeploymentDiscovery(t, server, tokens, readOnly, machine, flat, flatHash, true, request)
			var deployed bool
			require.NoError(t, db.QueryRow(t.Context(), `SELECT EXISTS (SELECT 1 FROM pipeline_deployments WHERE id=71)`).Scan(&deployed))
			require.False(t, deployed)
		})
		t.Run("reviewed pin retains the originating trigger authorization without deployment", func(t *testing.T) {
			var protected bool
			require.NoError(t, db.QueryRow(t.Context(), `SELECT protected FROM environments WHERE id=71`).Scan(&protected))
			t.Cleanup(func() {
				_, err := db.Exec(context.WithoutCancel(t.Context()), `UPDATE environments SET protected=$1 WHERE id=71`, protected)
				require.NoError(t, err)
			})
			exec(t, `UPDATE environments SET protected=false WHERE id=71`)
			raw := request(t, http.MethodPost, path, writer, compiledRequest, http.StatusOK)
			var preview api.PipelineDeploymentPreview
			require.NoError(t, json.Unmarshal([]byte(raw), &preview))
			checkReviewedTriggerPinUpdates(t, db, writer, machine, digest, preview, request, modern, legacy)
		})
		t.Run("confirm the reviewed deployment with current authority", func(t *testing.T) {
			checkReviewedDeployment(t, db, bindingService, readOnly, writer, machine, flatHash, flat, request, modern, legacy, admission)
		})
		t.Run("confirms a compiled deployment with current authority", func(t *testing.T) {
			specialized, err := catalog.CreateRevision(t.Context(), "first", "visible", "compile-contract", "specialized", json.RawMessage(
				`{"apiVersion":"v3.2.0","kind":"DataContract","id":"compile-contract","version":"2","schema":[{"id":"row","name":"Orders","properties":[{"id":"id","name":"id","logicalType":"${KIND:-integer}","required":true}]}]}`))
			require.NoError(t, err)
			checkReviewedCompiledDeployment(t, db, writer, machine, hash, digest, specialized.Digest, request, modern, legacy)
		})
		var revision int
		require.NoError(t, db.QueryRow(t.Context(), `SELECT revision FROM pipeline_deployments WHERE id=71`).Scan(&revision))
		require.Equal(t, 2, revision)
		var savedOperation json.RawMessage
		require.NoError(t, db.QueryRow(t.Context(), `SELECT data FROM queries WHERE id=104`).Scan(&savedOperation))
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(t.Context()), `UPDATE queries SET data=$1 WHERE id=104`, savedOperation)
			require.NoError(t, err)
		})
		exec(t, `UPDATE queries SET data=jsonb_set(data,'{statement}','"synthetic-replacement"') WHERE id=104`)
		for _, token := range []string{readOnly, machine} {
			request(t, http.MethodPost, path, token, flatRequest, http.StatusOK)
			request(t, http.MethodPost, path, token, compiledRequest, http.StatusForbidden)
		}
		exec(t, `INSERT INTO authorization_scoped_grants (organization_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,15,203,'resource','datasources',107)`)
		request(t, http.MethodPost, path, native, compiledRequest, http.StatusOK)
		exec(t, `DELETE FROM authorization_scoped_grants WHERE role_id=203`)
		for _, token := range []string{readOnly, machine} {
			request(t, http.MethodPost, path, token, flatRequest, http.StatusForbidden)
			request(t, http.MethodPost, path, token, compiledRequest, http.StatusForbidden)
		}
	}) {
		return
	}
	exec(t, `DELETE FROM authorization_scoped_grants WHERE role_id=203`)
	request(t, http.MethodPost, path, writer, "", http.StatusForbidden)
	request(t, http.MethodPost, path, machine, "", http.StatusForbidden)
	planCount(1)
	// This SQL validation uses cached schema and never loads the saved statement.
	t.Run("validation separates read consent from saved results", func(t *testing.T) {
		checkDelegatedValidation(t, db, authored, readOnly, writer, machine, request, server, tokens)
	})
}

func checkDelegatedValidation(t *testing.T, db *pgxpool.Pool, authored, readOnly, writer, machine string, request func(*testing.T, string, string, string, string, int) string, server *transport.Server, tokens *mcpauthsvc.TokenService) {
	t.Helper()
	const path = "/organizations/first/projects/visible/environments/catalog-qa/pipeline-validation"
	const changed = `{"metadata":{"slug":"catalog","name":"Synthetic validation"},"steps":[{"kind":"query","slug":"compile-read","query":{"data_source_ref":"compile-ref","operation_type":"sql","operation_ref":"fetch-orders"}}]}`
	withRuntimeInput := strings.Replace(changed, `"operation_type":"sql"`, `"operation_type":"sql","parameters":{"label":"{{runtime.env.COMPILE_LABEL}}"}`, 1)
	badRevision := strings.Replace(authored, `"revision_slug":"v1"`, `"revision_slug":"unavailable"`, 1)
	validate := func(t *testing.T, path, token, spec string, status int) string {
		t.Helper()
		return request(t, http.MethodPost, path, token, `{"spec":`+spec+`}`, status)
	}
	const environment = "catalog-qa"
	const tool = "validate_pipeline"
	permissionsArgs := func(env, spec string) string {
		return fmt.Sprintf(`{"path":{"project_slug":"visible","environment_slug":%q},"body":{"spec":%s}}`, env, spec)
	}
	modern := newMCPFixtureCall(t, server, tokens)
	legacy := newMCPFixtureCallForVersion(t, server, tokens, "2025-11-25")
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(t.Context()), `
ALTER TABLE drift_impact_reports DROP CONSTRAINT IF EXISTS fixture_refuse_impact_report;
DELETE FROM pipeline_validation_results WHERE project_environment_id=71 AND pipeline_slug='catalog' AND source='api';
DELETE FROM drift_impact_reports WHERE pipeline_spec_id=71 AND slug LIKE 'contract-impact-catalog-%';
UPDATE drift_impact_reports SET status='open' WHERE pipeline_spec_id=71 AND slug='local-drift';
`)
		require.NoError(t, err)
	})
	expectCounts := func(wantHistory, wantReports int) {
		t.Helper()
		var history, reports int
		require.NoError(t, db.QueryRow(t.Context(), `
SELECT (SELECT count(*) FROM pipeline_validation_results WHERE project_environment_id=71 AND pipeline_slug='catalog' AND source='api'),
       (SELECT count(*) FROM drift_impact_reports WHERE pipeline_spec_id=71 AND slug LIKE 'contract-impact-catalog-%')
`).Scan(&history, &reports))
		require.Equal(t, wantHistory, history)
		require.Equal(t, wantReports, reports)
	}
	reports := validate(t, path, readOnly, changed, http.StatusOK)
	require.Contains(t, reports, "PIPELINE_CONTRACT_IMPACT_BREAKING")
	require.NotContains(t, reports, "impact_report")
	require.JSONEq(t, reports, mcpStructuredResult(t, modern(readOnly, tool, permissionsArgs(environment, changed), http.StatusOK)))
	duplicate := strings.Replace(changed, `"slug":"catalog"`, `"slug":"hidden","slug":"catalog"`, 1)
	requireMCPErrorCode(t, modern(readOnly, tool, permissionsArgs(environment, duplicate), http.StatusOK), "VALIDATION_FAILED")
	emptyCandidate := `{"metadata":{"slug":"catalog","name":"Synthetic validation"},"steps":[]}`
	requireMCPErrorCode(t, modern(writer, tool, permissionsArgs(environment, emptyCandidate), http.StatusOK), "VALIDATION_FAILED")
	resolved := validate(t, path, readOnly, withRuntimeInput, http.StatusOK)
	require.NotContains(t, resolved, "synthetic-private-runtime")
	bad := validate(t, path, readOnly, badRevision, http.StatusOK)
	require.Contains(t, bad, `"valid":false`)
	require.Contains(t, bad, "ODCS")
	expectCounts(0, 0)
	validate(t, strings.Replace(path, "/first/", "/second/", 1), readOnly, changed, http.StatusUnauthorized)
	validate(t, strings.Replace(path, "catalog-qa", "catalog-staging", 1), machine, changed, http.StatusForbidden)
	requireMCPErrorCode(t, legacy(machine, tool, permissionsArgs("catalog-staging", changed), http.StatusOK), "AUTH_FORBIDDEN")
	_, err := db.Exec(t.Context(), `ALTER TABLE drift_impact_reports ADD CONSTRAINT fixture_refuse_impact_report CHECK (slug NOT LIKE 'contract-impact-catalog-%')`)
	require.NoError(t, err)
	reports = validate(t, path, writer, changed, http.StatusOK)
	require.Contains(t, reports, "PIPELINE_CONTRACT_IMPACT_BREAKING")
	require.NotContains(t, reports, "impact_report")
	var originalStatus string
	require.NoError(t, db.QueryRow(t.Context(), `SELECT status FROM drift_impact_reports WHERE pipeline_spec_id=71 AND slug='local-drift'`).Scan(&originalStatus))
	require.Equal(t, "open", originalStatus)
	expectCounts(1, 0)
	_, err = db.Exec(t.Context(), `ALTER TABLE drift_impact_reports DROP CONSTRAINT fixture_refuse_impact_report`)
	require.NoError(t, err)
	for _, token := range []string{writer, machine} {
		reports := validate(t, path, token, changed, http.StatusOK)
		require.Contains(t, reports, `"impact_report"`)
		validate(t, path, token, badRevision, http.StatusOK)
	}
	machineReport := mcpStructuredResult(t, legacy(machine, tool, permissionsArgs(environment, changed), http.StatusOK))
	require.Contains(t, machineReport, `"impact_report"`)
	require.JSONEq(t, bad, mcpStructuredResult(t, legacy(machine, tool, permissionsArgs(environment, badRevision), http.StatusOK)))
	expectCounts(7, 3)
	_, err = db.Exec(t.Context(), `DELETE FROM authorization_scoped_grants WHERE role_id=205 AND target_kind='environment_runtime_variables'`)
	require.NoError(t, err)
	validate(t, path, readOnly, withRuntimeInput, http.StatusForbidden)
	validate(t, path, machine, withRuntimeInput, http.StatusForbidden)
	requireMCPErrorCode(t, legacy(machine, tool, permissionsArgs(environment, withRuntimeInput), http.StatusOK), "AUTH_FORBIDDEN")
	_, err = db.Exec(t.Context(), `DELETE FROM authorization_scoped_grants WHERE role_id=204`)
	require.NoError(t, err)
	validate(t, path, readOnly, badRevision, http.StatusForbidden)
	validate(t, path, machine, badRevision, http.StatusForbidden)
	requireMCPErrorCode(t, modern(readOnly, tool, permissionsArgs(environment, badRevision), http.StatusOK), "AUTH_FORBIDDEN")
	expectCounts(7, 3)
}
