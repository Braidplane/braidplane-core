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
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/odcscontractsvc"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
)

func checkReviewedResourceScope(t *testing.T, db *pgxpool.Pool, beforeResolve *func(context.Context, model.AuthorizationTarget) error, policy authorization.Service, service pipelinesvc.Service, user, machine string,
	request func(*testing.T, string, string, string, string, int) string, call, legacyCall mcpFixtureCall,
) {
	t.Helper()
	const (
		base        = "/organizations/first/projects/visible/environments/scoped-deploy-qa/pipelines/scoped-deployment"
		path        = `{"project_slug":"visible","environment_slug":"scoped-deploy-qa","pipeline_slug":"scoped-deployment"}`
		previewTool = "preview_deployment_targets"
		deployTool  = "confirm_pipeline_deployment"
		document    = `{"apiVersion":"v3.2.0","kind":"DataContract","id":"scoped-deployment-contract","version":"1","schema":[{"id":"row","name":"Rows","properties":[{"id":"id","name":"id","logicalType":"integer","required":true}]}]}`
		contractRef = `{"contract_slug":"scoped-deployment-contract","revision_slug":"v1","schema_object_id":"row","representation":"rows"}`
		config      = `{"endpoint":"https://scoped-storage.example.test","region":"test-region","bucket":"scope-fixture","prefix":"/private-prefix/","force_path_style":true}`
		authored    = `{"metadata":{"slug":"scoped-deployment","name":"Scoped deployment"},"steps":[
			{"kind":"query","slug":"read","query":{"data_source_ref":"objects","operation_type":"s3","operation_ref":"scoped-get","output_contract_ref":` + contractRef + `}},
			{"kind":"sink","slug":"write","sink":{"input":"read","data_source_ref":"objects","operation_type":"s3","operation_ref":"scoped-put","input_contract_ref":` + contractRef + `,"idempotency_class":"naturally_idempotent","config":{"key":"private-output.json","format":"json","overwrite":true}}}
		]}`
		scopeConfig = `"s3":{"endpoint":"https://scoped-storage.example.test","region":"test-region","bucket":"scope-fixture","prefix":"private-prefix","dynamic_key":false,"force_path_style":true}`
	)
	exec := func(statement string, args ...any) {
		t.Helper()
		_, err := db.Exec(t.Context(), statement, args...)
		require.NoError(t, err)
	}
	t.Cleanup(func() {
		*beforeResolve = nil
		_, err := db.Exec(context.WithoutCancel(t.Context()), `
DELETE FROM authorization_scoped_grants WHERE role_id BETWEEN 4011 AND 4014;
DELETE FROM roles WHERE id BETWEEN 4011 AND 4014;
DELETE FROM pipeline_deployments WHERE project_environment_id=4011;
DELETE FROM pipeline_deployment_resolutions WHERE project_environment_id=4011;
DELETE FROM project_environments WHERE id=4011;
DELETE FROM environments WHERE id=4011;
DELETE FROM pipeline_compiled_plans WHERE project_id=11 AND pipeline_slug='scoped-deployment';
DELETE FROM pipeline_specs WHERE id=4011;
DELETE FROM odcs_contracts WHERE project_id=11 AND slug='scoped-deployment-contract';
DELETE FROM data_sources WHERE id=4011;
DELETE FROM credentials WHERE id=4011;
DELETE FROM events WHERE organization_id=10 AND metadata->>'environment_slug'='scoped-deploy-qa';`)
		require.NoError(t, err)
	})
	catalog := odcscontractsvc.New(postgres.NewTransactionManager(db), odcscontracts.NewRepository(), projects.NewRepository(), compiledplans.NewRepository())
	_, err := catalog.CreateContract(t.Context(), "first", "visible", model.NewODCSContract{Slug: "scoped-deployment-contract", Name: "Scoped deployment", ODCSID: "scoped-deployment-contract"})
	require.NoError(t, err)
	_, err = catalog.CreateRevision(t.Context(), "first", "visible", "scoped-deployment-contract", "v1", json.RawMessage(document))
	require.NoError(t, err)

	pipeline, err := pipelinespec.Load("scoped-deployment.json", []byte(authored))
	require.NoError(t, err)
	canonical, err := json.Marshal(pipeline)
	require.NoError(t, err)
	hash := fmt.Sprintf("%x", sha256.Sum256(canonical))
	exec(`
INSERT INTO environments (id,organization_id,slug,name) VALUES (4011,10,'scoped-deploy-qa','Scoped deployment QA');
INSERT INTO project_environments (id,organization_id,project_id,environment_id) VALUES (4011,10,11,4011);
INSERT INTO credentials (id,organization_id,slug,kind,status,credential_type,encrypted_payload)
 VALUES (4011,10,'scoped-fixture-credential','static_secret','active','s3','unreadable-scoped-credential'::bytea);`)
	exec(`INSERT INTO data_sources (id,organization_id,credential_id,slug,name,type,config,is_active)
 VALUES (4011,10,4011,'scoped-storage-fixture','Scoped object storage','s3',$1,true)`, config)
	exec(`
WITH spec AS (
 INSERT INTO pipeline_specs (id,project_id,slug,name,spec_jsonb,spec_hash,source_path,source_ref,last_applied_commit)
 VALUES (4011,11,'scoped-deployment','Scoped deployment',$1,$2,'pipelines/scoped.json','refs/heads/main',repeat('c',40))
 RETURNING id,project_id,slug,spec_jsonb,spec_hash,last_applied_commit,source_path
)
INSERT INTO pipeline_versions (id,project_id,pipeline_slug,spec_jsonb,spec_hash,git_commit_sha,source_path)
SELECT id,project_id,slug,spec_jsonb,spec_hash,last_applied_commit,source_path FROM spec;`, canonical, hash)
	exec(`
UPDATE pipeline_specs SET current_version_id=4011 WHERE id=4011;
INSERT INTO pipeline_references (id,project_id,slug,name,current_version_id)
 VALUES (4011,11,'scoped-deployment','Scoped deployment',4011);
INSERT INTO data_source_refs (id,pipeline_spec_id,slug,name,data_source_type,required_capabilities)
 VALUES (4011,4011,'objects','Scoped storage','s3',ARRAY['pipeline_source','pipeline_sink']);
INSERT INTO data_source_bindings (id,organization_id,project_id,pipeline_spec_id,project_environment_id,data_source_ref_id,data_source_id)
 VALUES (4011,10,11,4011,4011,4011,4011);
INSERT INTO queries (id,data_source_id,slug,name,data) VALUES
 (4011,4011,'scoped-get','Scoped read',jsonb_build_object('statement','{"type":"s3","operation":"read","format":"json","key":"private-input.json"}'::text)),
 (4012,4011,'scoped-put','Scoped write',jsonb_build_object('statement','{"type":"s3","operation":"write","format":"json","key":"private-output.json","overwrite":true}'::text));
INSERT INTO roles (id,organization_id,name,slug) VALUES
 (4011,10,'Scoped deployment editor','scoped-deployment-editor'),
 (4012,10,'Scoped source reader','scoped-source-reader'),
 (4013,10,'Scoped operation reader','scoped-operation-reader'),
 (4014,10,'Scoped contract reader','scoped-contract-reader');
INSERT INTO permissions (resource,action) VALUES ('pipelines','read'),('pipelines','update'),('pipelines','execute'),
 ('environments','read'),('datasources','read'),('queries','read'),('projects','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 4011,id FROM permissions
 WHERE (resource,action) IN (('pipelines','read'),('pipelines','update'),('pipelines','execute'),('environments','read'))
 UNION ALL SELECT 4012,id FROM permissions WHERE (resource,action)=('datasources','read')
 UNION ALL SELECT 4013,id FROM permissions WHERE (resource,action)=('queries','read')
 UNION ALL SELECT 4014,id FROM permissions WHERE (resource,action)=('projects','read');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10, actor.member, actor.key, target.role, target.scope, target.kind, target.id
FROM (VALUES (19,NULL::bigint),(NULL::bigint,15)) actor(member,key)
CROSS JOIN (
 VALUES (4011,'environment','environments',4011),(4011,'resource','pipelines',4011),
 (4012,'resource','data_source_bindings',4011),(4012,'resource','datasources',4011),
 (4013,'resource','queries',4011),(4013,'resource','queries',4012)
) target(role,scope,kind,id);`)
	grantContract := `
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10,actor.member,actor.key,4014,'resource','contracts',c.id
 FROM odcs_contracts c CROSS JOIN (VALUES (19,NULL::bigint),(NULL::bigint,15)) actor(member,key)
 WHERE c.project_id=11 AND c.slug='scoped-deployment-contract';`
	exec(grantContract)

	scope := func(operation string) string {
		return fmt.Sprintf(`{"policy_id":"s3/relative-key/v1","data_source":"objects","operation":%q,"contract":"scoped-deployment-contract","revision":"v1","object_id":"row","representation":"rows",%s}`, operation, scopeConfig)
	}
	compileBody := fmt.Sprintf(`{"resource_scopes":[{"step":"read","role":"query","scope":%s},{"step":"write","role":"sink","scope":%s}]}`, scope("scoped-get"), scope("scoped-put"))
	compileArgs := fmt.Sprintf(`{"path":{"project_slug":"visible","pipeline_slug":"scoped-deployment","spec_hash":%q},"query":{"environment_slug":"scoped-deploy-qa"},"body":%s}`, hash, compileBody)
	restPlan := request(t, http.MethodPost, "/organizations/first/projects/visible/pipelines/scoped-deployment/versions/"+hash+"/compiled-plans?environment_slug=scoped-deploy-qa",
		user, compileBody, http.StatusOK)
	var plan api.PipelineCompiledPlan
	require.NoError(t, json.Unmarshal([]byte(restPlan), &plan))
	require.NotEmpty(t, plan.Digest)
	require.Len(t, plan.Operations, 2)
	require.JSONEq(t, fmt.Sprintf(`{"digest":%q,"spec_hash":%q}`, plan.Digest, hash),
		mcpStructuredResult(t, call(user, "compile_pipeline_version", compileArgs, http.StatusOK)))

	args := func(body string) string { return `{"path":` + path + `,"body":` + body + `}` }
	candidate := fmt.Sprintf(`{"spec_hash":%q,"compiled_plan_digest":%q}`, hash, plan.Digest)
	preview := func(token, body string, invoke mcpFixtureCall) api.PipelineDeploymentPreview {
		t.Helper()
		raw := request(t, http.MethodPost, base+"/deployment:preview", token, body, http.StatusOK)
		require.JSONEq(t, raw, mcpStructuredResult(t, invoke(token, previewTool, args(body), http.StatusOK)))
		for _, private := range []string{"scoped-storage.example.test", "private-prefix", "private-input.json", "private-output.json", "scoped-fixture-credential"} {
			require.NotContains(t, raw, private)
		}
		var review api.PipelineDeploymentPreview
		require.NoError(t, json.Unmarshal([]byte(raw), &review))
		require.Len(t, review.CandidateTargets, 2)
		return review
	}
	confirm := func(body string, review api.PipelineDeploymentPreview) string {
		return strings.TrimSuffix(body, "}") + fmt.Sprintf(`,"preview_digest":%q,"expected_revision":%d}`, review.PreviewDigest, review.DeploymentRevision)
	}
	review := preview(user, candidate, call)
	exec(`DELETE FROM authorization_scoped_grants WHERE role_id=4014`)
	request(t, http.MethodPost, base+"/deployment:preview", user, candidate, http.StatusForbidden)
	require.Contains(t, call(user, deployTool, args(confirm(candidate, review)), http.StatusOK), "AUTH_FORBIDDEN")
	exec(grantContract)
	exec(`DELETE FROM authorization_scoped_grants WHERE role_id=4013 AND member_id=19 AND target_id=4012`)
	require.Contains(t, call(user, previewTool, args(candidate), http.StatusOK), "PIPELINE_DEPLOYMENT_TARGET_FORBIDDEN")
	exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
VALUES (10,19,4013,'resource','queries',4012);`)

	for _, drift := range []struct{ field, value string }{
		{"endpoint", `"https://other-storage.example.test"`},
		{"region", `"other-region"`},
		{"bucket", `"other-bucket"`},
		{"prefix", `"other-prefix"`},
		{"force_path_style", "false"},
	} {
		exec(`UPDATE data_sources SET config=jsonb_set($1::jsonb,ARRAY[$2::text],$3::jsonb) WHERE id=4011`, config, drift.field, drift.value)
		require.Contains(t, call(user, previewTool, args(candidate), http.StatusOK), "PIPELINE_DEPLOYMENT_TARGET_FORBIDDEN", drift.field)
	}
	exec(`UPDATE data_sources SET config=$1 WHERE id=4011`, config)
	review = preview(user, candidate, call)
	var changedAfterSnapshot bool
	*beforeResolve = func(ctx context.Context, target model.AuthorizationTarget) error {
		if target.Kind != "queries" || target.Slug != "scoped-get" {
			return nil
		}
		_, err := db.Exec(ctx, `UPDATE data_sources SET config=jsonb_set(config,'{bucket}','"racing-bucket"') WHERE id=4011`)
		changedAfterSnapshot = err == nil
		return err
	}
	requireMCPErrorCode(t, call(user, deployTool, args(confirm(candidate, review)), http.StatusOK), "PIPELINE_DEPLOYMENT_PREVIEW_STALE")
	require.True(t, changedAfterSnapshot, "a concurrent write must reach the locked source")
	*beforeResolve = nil
	exec(`UPDATE data_sources SET config=$1 WHERE id=4011`, config)

	first := mcpStructuredResult(t, call(user, deployTool, args(confirm(candidate, preview(user, candidate, call))), http.StatusOK))
	var deployed api.PipelineDeployment
	require.NoError(t, json.Unmarshal([]byte(first), &deployed))
	require.EqualValues(t, 1, deployed.Revision)
	require.NotNil(t, deployed.CurrentResolutionDigest)

	second := mcpStructuredResult(t, legacyCall(machine, deployTool, args(confirm(candidate, preview(machine, candidate, legacyCall))), http.StatusOK))
	require.NoError(t, json.Unmarshal([]byte(second), &deployed))
	require.EqualValues(t, 2, deployed.Revision)
	require.Equal(t, api.EventActorType("api_key"), deployed.DeployedByActorType)

	third := request(t, http.MethodPost, base+":deploy", user, confirm(candidate, preview(user, candidate, call)), http.StatusOK)
	require.NoError(t, json.Unmarshal([]byte(third), &deployed))
	require.EqualValues(t, 3, deployed.Revision)
	rollback := fmt.Sprintf(`{"spec_hash":%q,"resolution_digest":%q}`, hash, *deployed.CurrentResolutionDigest)
	retainedDigest := *deployed.CurrentResolutionDigest
	rollbackReview := preview(user, rollback, call)
	exec(`DELETE FROM authorization_scoped_grants WHERE role_id=4014`)
	requireMCPErrorCode(t, call(user, deployTool, args(confirm(rollback, rollbackReview)), http.StatusOK), "AUTH_FORBIDDEN")
	exec(grantContract)
	exec(`UPDATE data_sources SET config=jsonb_set(config,'{bucket}','"changed-before-rollback"') WHERE id=4011`)
	requireMCPErrorCode(t, call(user, deployTool, args(confirm(rollback, rollbackReview)), http.StatusOK), "PIPELINE_DEPLOYMENT_PREVIEW_STALE")
	exec(`UPDATE data_sources SET config=$1 WHERE id=4011`, config)
	for _, c := range []struct {
		token  string
		invoke mcpFixtureCall
	}{{user, call}, {machine, legacyCall}} {
		result := mcpStructuredResult(t, c.invoke(c.token, deployTool, args(confirm(rollback, preview(c.token, rollback, c.invoke))), http.StatusOK))
		require.NoError(t, json.Unmarshal([]byte(result), &deployed))
		require.NotNil(t, deployed.CurrentResolutionDigest)
		require.NotEqual(t, retainedDigest, *deployed.CurrentResolutionDigest)
	}
	restRollback := request(t, http.MethodPost, base+":deploy", user, confirm(rollback, preview(user, rollback, call)), http.StatusOK)
	require.NoError(t, json.Unmarshal([]byte(restRollback), &deployed))
	require.EqualValues(t, 6, deployed.Revision)

	var materialization []byte
	require.NoError(t, db.QueryRow(t.Context(), `SELECT materialization FROM pipeline_deployment_resolutions
WHERE project_environment_id=4011 AND digest=$1`, *deployed.CurrentResolutionDigest).Scan(&materialization))
	// Exercise the existing stored-resolution revalidation with real OPA facts and a synthetic verified caller.
	principal := authorization.DelegatedPrincipal{Organization: "first", User: "member", PrincipalID: "member:19"}
	const operation = "previewPipelineDeployment"
	ctx := authorization.WithDelegatedPrincipal(t.Context(), principal,
		[]string{authorization.DelegationScopeKey(principal.Source(), operation)}, func(context.Context, postgres.DBTX) error { return nil })
	ctx = authorization.WithPipelineInputAuthorization(ctx, policy, operation)
	snapshot := &model.PipelineCompletionSnapshot{
		PipelineSlug: "scoped-deployment", VersionHash: hash,
		ResolutionDigest: *deployed.CurrentResolutionDigest, Materialization: materialization,
	}
	require.NoError(t, service.ValidateCompletionExecutionContext(ctx, "first", "visible", "scoped-deploy-qa", snapshot))
	exec(`UPDATE data_sources SET config=jsonb_set(config,'{bucket}','"changed-after-deploy"') WHERE id=4011`)
	require.ErrorIs(t, service.ValidateCompletionExecutionContext(ctx, "first", "visible", "scoped-deploy-qa", snapshot), pipelinesvc.ErrDeploymentPreviewDenied)

	t.Run("expands a shared reference only with exact authority and a stable review", func(t *testing.T) {
		t.Cleanup(func() {
			*beforeResolve = nil
			_, err := db.Exec(context.WithoutCancel(t.Context()), `
DELETE FROM authorization_scoped_grants WHERE role_id=4015 OR (role_id=4011 AND target_id=4012 AND target_kind='environments') OR (role_id=4012 AND target_id=4012 AND target_kind IN ('data_source_bindings','datasources'));
DELETE FROM roles WHERE id=4015;
DELETE FROM data_source_bindings WHERE id=4012;
DELETE FROM project_environments WHERE id=4012;
DELETE FROM environments WHERE id=4012;
DELETE FROM data_sources WHERE id=4012;`)
			require.NoError(t, err)
		})
		var ambientRoleIDs, ambientPermissionIDs []int64
		// Check the explicit binding and source grants even when earlier fixtures allow organization-wide reads.
		require.NoError(t, db.QueryRow(t.Context(), `
WITH ambient_roles AS (
    SELECT role_id FROM organization_members WHERE organization_id=10 AND id=19
    UNION SELECT role_id FROM api_keys WHERE organization_id=10 AND id=15
    UNION SELECT role_id FROM authorization_scoped_grants
    WHERE organization_id=10 AND scope='organization' AND (member_id=19 OR api_key_id=15)
), removed AS (
    DELETE FROM role_permissions rp USING permissions p, ambient_roles r
    WHERE rp.role_id=r.role_id AND rp.permission_id=p.id AND p.resource='datasources' AND p.action IN ('read','update')
    RETURNING rp.role_id,rp.permission_id
)
SELECT coalesce(array_agg(role_id ORDER BY role_id,permission_id), '{}'::bigint[]),
       coalesce(array_agg(permission_id ORDER BY role_id,permission_id), '{}'::bigint[]) FROM removed`).Scan(&ambientRoleIDs, &ambientPermissionIDs))
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(t.Context()), `INSERT INTO role_permissions (role_id,permission_id)
SELECT * FROM unnest($1::bigint[],$2::bigint[])`, ambientRoleIDs, ambientPermissionIDs)
			require.NoError(t, err)
		})
		exec(`UPDATE data_sources SET config=$1 WHERE id=4011`, config)
		exec(`
INSERT INTO environments (id,organization_id,slug,name) VALUES (4012,10,'scoped-deploy-other','Private other deployment');
INSERT INTO project_environments (id,organization_id,project_id,environment_id) VALUES (4012,10,11,4012);
INSERT INTO data_source_bindings (id,organization_id,project_id,pipeline_spec_id,project_environment_id,data_source_ref_id,data_source_id)
 VALUES (4012,10,11,4011,4012,4011,4011);
INSERT INTO roles (id,organization_id,name,slug) VALUES (4015,10,'Scoped reference writer','scoped-reference-writer');
INSERT INTO permissions (resource,action) VALUES ('datasources','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 4015,id FROM permissions WHERE (resource,action)=('datasources','update');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
 VALUES (10,19,NULL,4012,'resource','data_source_refs',4011),(10,NULL,15,4012,'resource','data_source_refs',4011);
UPDATE data_source_refs SET required_capabilities=ARRAY['pipeline_source'] WHERE id=4011;`)
		const grantsToOtherBinding = `
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
 VALUES (10,19,NULL,4012,'resource','data_source_bindings',4012),(10,NULL,15,4012,'resource','data_source_bindings',4012),
        (10,19,NULL,4011,'environment','environments',4012),(10,NULL,15,4011,'environment','environments',4012);`
		expansionApplied := func() bool {
			t.Helper()
			var applied bool
			require.NoError(t, db.QueryRow(t.Context(), `SELECT 'pipeline_sink'=ANY(required_capabilities) FROM data_source_refs WHERE id=4011`).Scan(&applied))
			return applied
		}
		raw := request(t, http.MethodPost, base+"/deployment:preview", user, candidate, http.StatusForbidden)
		require.NotContains(t, raw, "scoped-deploy-other")
		requireMCPErrorCode(t, legacyCall(machine, previewTool, args(candidate), http.StatusOK), "AUTH_FORBIDDEN")
		exec(grantsToOtherBinding)
		exec(`INSERT INTO data_sources (id,organization_id,credential_id,slug,name,type,config,is_active)
 VALUES (4012,10,4011,'scoped-storage-other','Other private storage','s3',$1,true)`, config)
		exec(`UPDATE data_source_bindings SET data_source_id=4012 WHERE id=4012`)
		request(t, http.MethodPost, base+"/deployment:preview", user, candidate, http.StatusForbidden)
		exec(`INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
 VALUES (10,19,NULL,4012,'resource','datasources',4012),(10,NULL,15,4012,'resource','datasources',4012);`)
		review := preview(user, candidate, call)
		require.NotNil(t, review.ReferenceExpansions)
		require.Equal(t, []api.PipelineDeploymentReferenceExpansion{{
			ReferenceSlug: "objects", CurrentCapabilities: []api.DataSourceRefCapability{"pipeline_source"},
			RequiredCapabilities: []api.DataSourceRefCapability{"pipeline_source", "pipeline_sink"}, AffectedBindings: 2,
		}}, *review.ReferenceExpansions)
		require.False(t, expansionApplied())
		request(t, http.MethodPost, base+":deploy", user, confirm(candidate, review), http.StatusForbidden)
		exec(`INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
 VALUES (10,19,NULL,4015,'resource','data_source_refs',4011),(10,NULL,15,4015,'resource','data_source_refs',4011);`)
		const otherEnvironment = "scoped-deploy-other"
		exec(`UPDATE environments SET protected=true WHERE id=4012`)
		otherProtectedReview := preview(user, candidate, call)
		require.NotNil(t, otherProtectedReview.ReferenceExpansions)
		require.Len(t, *otherProtectedReview.ReferenceExpansions, 1)
		otherExpansion := (*otherProtectedReview.ReferenceExpansions)[0]
		require.Nil(t, otherExpansion.ProtectedEnvironmentConfirmation)
		require.Equal(t, new([]api.Slug{otherEnvironment}), otherExpansion.AdditionalProtectedEnvironmentConfirmations)
		requireMCPErrorCode(t, call(user, deployTool, args(confirm(candidate, otherProtectedReview)), http.StatusOK), "DATA_SOURCE_REF_EXPANSION_REQUIRES_CONFIRMATION")
		requireMCPErrorCode(t, call(user, deployTool, args(confirm(candidate, review)), http.StatusOK), "PIPELINE_DEPLOYMENT_PREVIEW_STALE")
		exec(`UPDATE data_sources SET deleted_at=clock_timestamp() WHERE id=4012`)
		exec(`DELETE FROM authorization_scoped_grants WHERE member_id=19 AND role_id=4012 AND target_kind='datasources' AND target_id=4012`)
		requireMCPErrorCode(t, call(user, previewTool, args(candidate), http.StatusOK), "DATA_SOURCE_REF_EXPANSION_BINDING_UNAVAILABLE")
		confirmArchived := strings.TrimSuffix(confirm(candidate, otherProtectedReview), "}") + fmt.Sprintf(`,"additional_protected_environment_confirmations":[%q]}`, otherEnvironment)
		requireMCPErrorCode(t, call(user, deployTool, args(confirmArchived), http.StatusOK), "PIPELINE_DEPLOYMENT_PREVIEW_STALE")
		require.False(t, expansionApplied())
		exec(`UPDATE data_sources SET deleted_at=NULL WHERE id=4012`)
		exec(`INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
 VALUES (10,19,4012,'resource','datasources',4012)`)
		exec(`UPDATE environments SET protected=false WHERE id=4012`)
		exec(`UPDATE data_source_bindings SET updated_at=updated_at+interval '1 second' WHERE id=4012`)
		requireMCPErrorCode(t, call(user, deployTool, args(confirm(candidate, review)), http.StatusOK), "PIPELINE_DEPLOYMENT_PREVIEW_STALE")
		require.False(t, expansionApplied())

		review = preview(user, candidate, call)
		var changed bool
		*beforeResolve = func(ctx context.Context, target model.AuthorizationTarget) error {
			if changed || target.Kind != "data_source_refs" || target.Slug != "objects" {
				return nil
			}
			_, err := db.Exec(ctx, `UPDATE data_sources SET is_active=false WHERE id=4012`)
			changed = err == nil
			return err
		}
		requireMCPErrorCode(t, call(user, deployTool, args(confirm(candidate, review)), http.StatusOK), "PIPELINE_DEPLOYMENT_PREVIEW_STALE")
		require.True(t, changed)
		*beforeResolve = nil
		exec(`UPDATE data_sources SET is_active=true WHERE id=4012`)
		require.False(t, expansionApplied())

		review = preview(machine, candidate, legacyCall)
		mcpStructuredResult(t, legacyCall(machine, deployTool, args(confirm(candidate, review)), http.StatusOK))
		require.True(t, expansionApplied())
		require.Nil(t, preview(user, candidate, call).ReferenceExpansions)
		exec(`UPDATE data_source_refs SET required_capabilities=ARRAY['pipeline_source'] WHERE id=4011`)
		review = preview(user, candidate, call)
		request(t, http.MethodPost, base+":deploy", user, confirm(candidate, review), http.StatusOK)
		require.True(t, expansionApplied())

		const resetContract = `UPDATE data_source_refs SET required_capabilities=ARRAY['pipeline_source'] WHERE id=4011`
		const targetEnvironment = "scoped-deploy-qa"
		confirmProtected := func(review api.PipelineDeploymentPreview, environment string) string {
			return strings.TrimSuffix(confirm(candidate, review), "}") + fmt.Sprintf(`,"protected_environment_confirmation":%q}`, environment)
		}
		exec(resetContract)
		unprotectedReview := preview(user, candidate, call)
		exec(`UPDATE environments SET protected=true WHERE id=4011`)
		requireMCPErrorCode(t, call(user, deployTool, args(confirmProtected(unprotectedReview, targetEnvironment)), http.StatusOK), "PIPELINE_DEPLOYMENT_PREVIEW_STALE")
		protectedReview := preview(user, candidate, call)
		require.NotNil(t, protectedReview.ReferenceExpansions)
		require.Len(t, *protectedReview.ReferenceExpansions, 1)
		expansion := (*protectedReview.ReferenceExpansions)[0]
		require.NotNil(t, expansion.ProtectedEnvironmentConfirmation)
		require.Equal(t, targetEnvironment, *expansion.ProtectedEnvironmentConfirmation)
		requireMCPErrorCode(t, call(user, deployTool, args(confirm(candidate, protectedReview)), http.StatusOK), "PROTECTED_ENVIRONMENT_CONFIRMATION_REQUIRED")
		requireMCPErrorCode(t, call(user, deployTool, args(confirmProtected(protectedReview, "scoped-deploy-other")), http.StatusOK), "PROTECTED_ENVIRONMENT_CONFIRMATION_REQUIRED")

		exec(`UPDATE environments SET protected=true WHERE id=4012`)
		bothProtectedReview := preview(user, candidate, call)
		require.NotNil(t, bothProtectedReview.ReferenceExpansions)
		require.Len(t, *bothProtectedReview.ReferenceExpansions, 1)
		bothExpansion := (*bothProtectedReview.ReferenceExpansions)[0]
		require.Equal(t, new(targetEnvironment), bothExpansion.ProtectedEnvironmentConfirmation)
		require.Equal(t, new([]api.Slug{otherEnvironment}), bothExpansion.AdditionalProtectedEnvironmentConfirmations)
		requireMCPErrorCode(t, call(user, deployTool, args(confirmProtected(protectedReview, targetEnvironment)), http.StatusOK), "PIPELINE_DEPLOYMENT_PREVIEW_STALE")
		requireMCPErrorCode(t, call(user, deployTool, args(confirmProtected(bothProtectedReview, targetEnvironment)), http.StatusOK), "DATA_SOURCE_REF_EXPANSION_REQUIRES_CONFIRMATION")
		confirmBothProtected := func(review api.PipelineDeploymentPreview, other string) string {
			return strings.TrimSuffix(confirmProtected(review, targetEnvironment), "}") + fmt.Sprintf(`,"additional_protected_environment_confirmations":[%q]}`, other)
		}
		requireMCPErrorCode(t, call(user, deployTool, args(confirmBothProtected(bothProtectedReview, targetEnvironment)), http.StatusOK), "DATA_SOURCE_REF_EXPANSION_REQUIRES_CONFIRMATION")
		require.False(t, expansionApplied())

		for _, client := range []struct {
			token  string
			invoke mcpFixtureCall
		}{{user, call}, {machine, legacyCall}} {
			review := preview(client.token, candidate, client.invoke)
			mcpStructuredResult(t, client.invoke(client.token, deployTool, args(confirmBothProtected(review, otherEnvironment)), http.StatusOK))
			require.True(t, expansionApplied())
			exec(resetContract)
		}
		bothProtectedReview = preview(user, candidate, call)
		request(t, http.MethodPost, base+":deploy", user, confirmBothProtected(bothProtectedReview, otherEnvironment), http.StatusOK)
		require.True(t, expansionApplied())
		exec(resetContract)
		exec(`UPDATE environments SET protected=false WHERE id=4012`)
		protectedReview = preview(user, candidate, call)
		exec(`DELETE FROM authorization_scoped_grants WHERE role_id=4015 AND member_id=19`)
		request(t, http.MethodPost, base+":deploy", user, confirmProtected(protectedReview, targetEnvironment), http.StatusForbidden)
		require.False(t, expansionApplied())
		exec(`INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
 VALUES (10,19,4015,'resource','data_source_refs',4011)`)

		for _, client := range []struct {
			token  string
			invoke mcpFixtureCall
		}{{user, call}, {machine, legacyCall}} {
			review := preview(client.token, candidate, client.invoke)
			mcpStructuredResult(t, client.invoke(client.token, deployTool, args(confirmProtected(review, targetEnvironment)), http.StatusOK))
			require.True(t, expansionApplied())
			exec(resetContract)
		}
		review = preview(user, candidate, call)
		confirmOnlyTarget := strings.TrimSuffix(confirmProtected(review, targetEnvironment), "}") + `,"additional_protected_environment_confirmations":[]}`
		request(t, http.MethodPost, base+":deploy", user, confirmOnlyTarget, http.StatusOK)
		require.True(t, expansionApplied())
	})

	var runs, requests int
	require.NoError(t, db.QueryRow(t.Context(), `SELECT
 (SELECT count(*) FROM pipeline_runs WHERE project_environment_id=4011),
 (SELECT count(*) FROM execution_requests WHERE organization_id=10 AND data_source_id=4011)`).Scan(&runs, &requests))
	require.Zero(t, runs)
	require.Zero(t, requests)
}
