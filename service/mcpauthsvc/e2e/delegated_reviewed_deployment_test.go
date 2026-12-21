package e2e

import (
	"context"
	"crypto/sha256"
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
	pipelinevalidate "github.com/Braidplane/braidplane-core/pkg/pipeline/validate"
	"github.com/Braidplane/braidplane-core/pkg/proofidentity"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/proofreceiptsvc"
)

func checkReviewedDeployment(t *testing.T, db *pgxpool.Pool, bindingService proofreceiptsvc.BindingResolver, readOnly, writer, machine, hash string, flat []byte,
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
	t.Run("set up a missing reference before confirming deployment", func(t *testing.T) {
		originalHash := hash
		defer func() { hash = originalHash }()
		missing := strings.Replace(string(flat), `"data_source_ref":"compile-ref"`, `"data_source_ref":"new-source-ref"`, 1)
		hash = fmt.Sprintf("%x", sha256.Sum256([]byte(missing)))
		_, err := db.Exec(t.Context(), `INSERT INTO pipeline_versions (id,project_id,pipeline_slug,spec_jsonb,spec_hash)
			VALUES (2151,11,'catalog',$1,$2)`, missing, hash)
		require.NoError(t, err)
		exec(`
INSERT INTO roles (id,organization_id,name,slug) VALUES (2151,10,'Reference setup fixture','reference-setup-fixture');
INSERT INTO permissions (resource,action) VALUES ('datasources','create'),('datasources','update'),('datasources','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 2151,id FROM permissions
WHERE resource='datasources' AND action IN ('create','update','read');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,NULL,15,2151,'organization','organizations',10);`)
		defer exec(`
DELETE FROM pipeline_deployments WHERE project_environment_id=2150;
DELETE FROM data_source_bindings WHERE data_source_ref_id IN (SELECT id FROM data_source_refs WHERE pipeline_spec_id=71 AND slug='new-source-ref');
DELETE FROM data_source_refs WHERE pipeline_spec_id=71 AND slug='new-source-ref';
DELETE FROM pipeline_versions WHERE id=2151;
DELETE FROM authorization_scoped_grants WHERE role_id=2151;
DELETE FROM roles WHERE id=2151;`)
		candidate := fmt.Sprintf(`{"spec_hash":%q}`, hash)
		checkPreviewError := func() {
			t.Helper()
			const message = "Set up reference new-source-ref before reviewing again. Create it for this pipeline if needed"
			require.Contains(t, request(t, http.MethodPost, target+"/deployment:preview", writer, candidate, http.StatusBadRequest), message)
			for _, result := range []string{
				modern(writer, "preview_deployment_targets", args(candidate), http.StatusOK),
				legacy(machine, "preview_deployment_targets", args(candidate), http.StatusOK),
			} {
				requireMCPErrorCode(t, result, "PIPELINE_DEPLOYMENT_PREVIEW_UNAVAILABLE")
				require.Contains(t, result, message)
				require.NotContains(t, result, "first.example.test")
			}
			checkRevision(0)
		}
		denied := request(t, http.MethodPost, target+"/deployment:preview", writer, candidate, http.StatusForbidden)
		require.NotContains(t, denied, "new-source-ref")
		denied = modern(writer, "preview_deployment_targets", args(candidate), http.StatusOK)
		requireMCPErrorCode(t, denied, "AUTH_FORBIDDEN")
		require.NotContains(t, denied, "new-source-ref")
		exec(`INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
VALUES (10,19,2151,'resource','project_environments',2150)`)
		checkPreviewError()
		const create = `{"path":{"project_slug":"visible","pipeline_slug":"catalog"},"body":{"name":"Reviewed source","slug":"new-source-ref","data_source_type":"postgres","required_capabilities":["pipeline_source"]}}`
		requireMCPErrorCode(t, modern(readOnly, "create_data_source_ref", create, http.StatusOK), "AUTH_FORBIDDEN")
		require.Contains(t, mcpStructuredResult(t, legacy(machine, "create_data_source_ref", create, http.StatusOK)), "new-source-ref")
		request(t, http.MethodGet, "/organizations/first/projects/visible/pipelines/catalog/data-source-refs/new-source-ref", writer, "", http.StatusForbidden)
		checkPreviewError()
		exec(`INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
VALUES (10,19,2151,'organization','organizations',10)`)
		const bind = `{"path":{"project_slug":"visible","pipeline_slug":"catalog","environment_slug":"reviewed-deploy-qa","data_source_ref_slug":"new-source-ref"},"body":{"data_source_slug":"binding-base","protected_environment_confirmation":"reviewed-deploy-qa"}}`
		requireMCPErrorCode(t, modern(writer, "upsert_data_source_binding", strings.Replace(bind, `,"protected_environment_confirmation":"reviewed-deploy-qa"`, "", 1), http.StatusOK), "PROTECTED_ENVIRONMENT_CONFIRMATION_REQUIRED")
		require.Contains(t, mcpStructuredResult(t, modern(writer, "upsert_data_source_binding", bind, http.StatusOK)), "binding-base")
		p := preview(writer)
		require.Equal(t, "binding-base", p.CandidateTargets[0].DataSourceSlug)
		require.Contains(t, mcpStructuredResult(t, modern(writer, tool, args(body(p, "reviewed-deploy-qa")), http.StatusOK)), hash)
		checkRevision(1)
	})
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
	t.Run("requires exact Proof receipt and source at preview and confirmation", func(t *testing.T) {
		seedReviewedDeploymentProof(t, db, bindingService, hash)
		exec(`
DELETE FROM role_permissions rp USING permissions p
WHERE rp.role_id=72 AND rp.permission_id=p.id AND (p.resource,p.action)=('pipelines','read');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,2150,'resource','pipelines',71),(10,NULL,15,2150,'resource','pipelines',71);`)
		defer exec(`INSERT INTO role_permissions (role_id,permission_id) SELECT 72,id FROM permissions
WHERE (resource,action)=('pipelines','read') ON CONFLICT DO NOTHING`)
		checkProof := func(method, token string, receipt slug.Slug, status int) string {
			t.Helper()
			return request(t, http.MethodPost, target+method, token, fmt.Sprintf(`{"spec_hash":%q,"proof_receipt_slug":%q}`, hash, receipt), status)
		}
		const first = "reviewed-deploy-proof"
		const second = "reviewed-deploy-alternative"
		for _, token := range []string{writer, machine} {
			checkProof("/deployment:preview", token, first, http.StatusForbidden)
		}
		grantReceipt := func(receipt string) {
			t.Helper()
			_, err := db.Exec(t.Context(), `
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10, actor.member, actor.key, 2150, 'resource', 'proof_receipts', r.id
FROM proof_receipts r CROSS JOIN (VALUES (19,NULL::bigint),(NULL::bigint,15)) actor(member,key)
WHERE r.project_environment_id=2150 AND r.slug=$1;`, receipt)
			require.NoError(t, err)
		}
		grantReceipt(first)
		checkProof("/deployment:preview", writer, first, http.StatusForbidden)
		exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,202,'resource','datasources',2151),(10,NULL,15,202,'resource','datasources',2151);`)
		defer exec(`DELETE FROM authorization_scoped_grants WHERE role_id=202 AND target_kind='datasources' AND target_id=2151`)
		checkProof("/deployment:preview", writer, second, http.StatusForbidden)
		grantReceipt(second)
		withProof := func(raw, receipt string) string {
			return strings.TrimSuffix(raw, "}") + fmt.Sprintf(`,"proof_receipt_slug":%q}`, receipt)
		}
		parsePreview := func(raw, receipt string) api.PipelineDeploymentPreview {
			t.Helper()
			var selected api.PipelineDeploymentPreview
			require.NoError(t, json.Unmarshal([]byte(raw), &selected))
			require.NotNil(t, selected.ProofReceiptSlug)
			require.Equal(t, receipt, *selected.ProofReceiptSlug)
			return selected
		}
		request(t, http.MethodPost, target+":deploy", writer,
			withProof(body(preview(writer), "reviewed-deploy-qa"), first), http.StatusConflict)
		checkRevision(3)
		selected := parsePreview(checkProof("/deployment:preview", writer, first, http.StatusOK), first)
		raw := modern(writer, "preview_deployment_targets", args(fmt.Sprintf(`{"spec_hash":%q,"proof_receipt_slug":%q}`, hash, first)), http.StatusOK)
		require.Equal(t, selected, parsePreview(mcpStructuredResult(t, raw), first))
		confirmed := body(selected, "reviewed-deploy-qa")
		request(t, http.MethodPost, target+":deploy", writer, confirmed, http.StatusConflict)
		request(t, http.MethodPost, target+":deploy", writer, withProof(confirmed, second), http.StatusConflict)
		checkRevision(3)
		exec(`DELETE FROM authorization_scoped_grants WHERE member_id=19 AND role_id=202 AND target_kind='datasources' AND target_id=2151`)
		request(t, http.MethodPost, target+":deploy", writer, withProof(confirmed, first), http.StatusForbidden)
		checkRevision(3)
		exec(`INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
VALUES (10,19,202,'resource','datasources',2151)`)
		var linked api.PipelineDeployment
		result := mcpStructuredResult(t, modern(writer, tool, args(withProof(confirmed, first)), http.StatusOK))
		require.NoError(t, json.Unmarshal([]byte(result), &linked))
		require.NotNil(t, linked.ProofLink)
		require.Equal(t, first, linked.ProofLink.ReceiptId)
		checkRevision(4)
		selected = parsePreview(mcpStructuredResult(t, legacy(machine, "preview_deployment_targets",
			args(fmt.Sprintf(`{"spec_hash":%q,"proof_receipt_slug":%q}`, hash, second)), http.StatusOK)), second)
		result = mcpStructuredResult(t, legacy(machine, tool, args(withProof(body(selected, "reviewed-deploy-qa"), second)), http.StatusOK))
		require.NoError(t, json.Unmarshal([]byte(result), &linked))
		require.NotNil(t, linked.ProofLink)
		require.Equal(t, second, linked.ProofLink.ReceiptId)
		checkRevision(5)
		var links int
		require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM proof_lifecycle_links
WHERE project_environment_id=2150 AND kind='deployment'`).Scan(&links))
		require.Equal(t, 2, links)
		exec(`UPDATE proof_receipts SET receipt=jsonb_set(receipt, '{candidate,head_sha}', to_jsonb(repeat('e',40)))
WHERE project_environment_id=2150 AND slug='reviewed-deploy-proof'`)
		requireMCPErrorCode(t, modern(writer, "preview_deployment_targets",
			args(fmt.Sprintf(`{"spec_hash":%q,"proof_receipt_slug":%q}`, hash, first)), http.StatusOK), "PROOF_RECEIPT_LINK_MISMATCH")
		checkRevision(5)
		exec(`UPDATE proof_receipts SET receipt=jsonb_set(receipt, '{candidate,head_sha}', to_jsonb(repeat('c',40)))
WHERE project_environment_id=2150 AND slug='reviewed-deploy-proof'`)
		bindBaseline := func(receipt string) {
			t.Helper()
			_, err := db.Exec(t.Context(), `UPDATE proof_receipts r SET receipt=jsonb_set(receipt, '{deployed_compatibility}', jsonb_build_object(
 'pipeline_slug',d.pipeline_slug,'deployment_revision',d.revision,'baseline_spec_hash',v.spec_hash,'deployed_at',d.deployed_at,'impact','{}'::jsonb))
FROM pipeline_deployments d JOIN pipeline_versions v ON v.id=d.current_version_id
WHERE r.project_environment_id=d.project_environment_id AND d.project_environment_id=2150 AND r.slug=$1`, receipt)
			require.NoError(t, err)
		}
		bindBaseline(first)
		bindBaseline(second)
		selected = parsePreview(checkProof("/deployment:preview", writer, first, http.StatusOK), first)
		result = mcpStructuredResult(t, modern(writer, tool, args(withProof(body(selected, "reviewed-deploy-qa"), first)), http.StatusOK))
		require.NoError(t, json.Unmarshal([]byte(result), &linked))
		require.Equal(t, first, linked.ProofLink.ReceiptId)
		checkRevision(6)
		secondRequest := withProof(fmt.Sprintf(`{"spec_hash":%q}`, hash), second)
		requireMCPErrorCode(t, legacy(machine, "preview_deployment_targets", args(secondRequest), http.StatusOK), "PROOF_RECEIPT_LINK_MISMATCH")
		bindBaseline(second)
		selected = parsePreview(mcpStructuredResult(t, legacy(machine, "preview_deployment_targets", args(secondRequest), http.StatusOK)), second)
		exec(`UPDATE proof_change_candidates SET closed_at=now() WHERE id IN (SELECT candidate_id FROM proof_receipts WHERE project_environment_id=2150 AND slug='reviewed-deploy-alternative')`)
		requireMCPErrorCode(t, legacy(machine, tool, args(withProof(body(selected, "reviewed-deploy-qa"), second)), http.StatusOK), "PROOF_RECEIPT_LINK_MISMATCH")
		checkRevision(6)
		exec(`UPDATE proof_change_candidates SET closed_at=NULL WHERE id IN (SELECT candidate_id FROM proof_receipts WHERE project_environment_id=2150 AND slug='reviewed-deploy-alternative')`)
		result = mcpStructuredResult(t, legacy(machine, tool, args(withProof(body(selected, "reviewed-deploy-qa"), second)), http.StatusOK))
		require.NoError(t, json.Unmarshal([]byte(result), &linked))
		require.Equal(t, second, linked.ProofLink.ReceiptId)
		checkRevision(7)
	})
	var runs int
	require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM pipeline_runs WHERE project_environment_id=2150`).Scan(&runs))
	require.Zero(t, runs)
}

func seedReviewedDeploymentProof(t *testing.T, db *pgxpool.Pool, bindingService proofreceiptsvc.BindingResolver, hash string) {
	t.Helper()
	ctx := t.Context()
	const repoSlug = "reviewed-proof-repo"
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(ctx), `
DELETE FROM proof_lifecycle_links WHERE project_environment_id=2150;
DELETE FROM proof_receipts WHERE project_environment_id=2150;
DELETE FROM proof_evidence WHERE project_environment_id=2150;
DELETE FROM proof_change_candidates WHERE mapping_id IN (SELECT id FROM proof_change_candidate_mappings WHERE project_environment_id=2150);
DELETE FROM proof_change_candidate_mappings WHERE project_environment_id=2150;
DELETE FROM data_sources WHERE id=2151 AND slug='reviewed-proof-repo';
DELETE FROM credentials WHERE id=2151 AND slug='reviewed-proof-key';
UPDATE pipeline_versions SET git_commit_sha=NULL,source_path=NULL WHERE id=202;`)
		require.NoError(t, err)
	})
	_, err := db.Exec(ctx, `
INSERT INTO credentials (id,organization_id,slug,kind,status,credential_type,encrypted_payload)
VALUES (2151,10,'reviewed-proof-key','static_secret','active','github','synthetic-unresolvable-proof-key'::bytea);
INSERT INTO data_sources (id,organization_id,credential_id,slug,name,type,config,is_active)
VALUES (2151,10,2151,'reviewed-proof-repo','Reviewed proof source','github','{"repository":{"id":"42"}}',true);
INSERT INTO proof_change_candidate_mappings (organization_id,project_id,project_environment_id,data_source_id,provider,provider_connection_id,repository_id,target_ref,pipeline_path)
VALUES (10,11,2150,2151,'github','42','42','refs/heads/main','pipelines/catalog.json');
UPDATE pipeline_versions SET git_commit_sha=repeat('c',40),source_path='pipelines/catalog.json' WHERE id=202;`)
	require.NoError(t, err)
	var canonical []byte
	require.NoError(t, db.QueryRow(ctx, `SELECT spec_jsonb FROM pipeline_versions WHERE id=202`).Scan(&canonical))
	pipeline, err := pipelinevalidate.Load("pipelines/catalog.json", canonical)
	require.NoError(t, err)
	resolved, err := bindingService.ResolvePipelineDataSourceRefs(ctx, "first", "visible", "reviewed-deploy-qa", pipeline)
	require.NoError(t, err)
	binding, err := proofidentity.BindingFingerprint(resolved.Resolutions)
	require.NoError(t, err)
	capability, err := proofidentity.CapabilityFingerprint(pipeline, resolved.Resolutions)
	require.NoError(t, err)
	now := time.Now().UTC().Truncate(time.Microsecond)
	spec := "sha256:" + hash
	for i, receiptSlug := range []slug.Slug{"reviewed-deploy-proof", "reviewed-deploy-alternative"} {
		receipt := model.ProofReceipt{
			ID: receiptSlug, SchemaVersion: model.ProofReceiptSchemaVersion, CreatedAt: now, RetainUntil: now.Add(time.Hour),
			Candidate: model.ProofCandidateIdentity{
				OrganizationSlug: "first", ProjectSlug: "visible", EnvironmentSlug: "reviewed-deploy-qa",
				ProviderConnectionSlug: repoSlug, RepositoryID: "42", ChangeRequestID: fmt.Sprint(i + 1), HeadSHA: strings.Repeat("c", 40),
				TargetRef: "refs/heads/main", PipelinePath: "pipelines/catalog.json", SpecHash: spec, BindingFingerprint: binding,
				CapabilityFingerprint: capability, CompilerVersion: "fixture-compiler", PolicyVersion: "fixture-policy",
			},
			Claims: []model.ProofClaim{{
				Identity:    model.ProofClaimIdentity{Family: model.ProofClaimFamilySourceIdentity, PipelineVersionHash: spec, SemanticPath: "/source"},
				Description: "Synthetic proof link", RequiredEvidenceLevel: model.ProofEvidenceLevelStatic, Verdict: model.ProofVerdictUnverified,
			}},
		}
		receipt.AggregateVerdict = model.AggregateProofVerdict(receipt.Claims)
		require.NoError(t, receipt.Validate())
		raw, err := json.Marshal(receipt)
		require.NoError(t, err)
		_, err = db.Exec(ctx, `
WITH candidate AS (
    INSERT INTO proof_change_candidates (organization_id,mapping_id,slug,candidate_key,change_request_id,source_ref,head_sha,source_sha256,spec_hash,canonical_spec)
    SELECT 10,m.id,$1,$2,$3,'feature',repeat('c',40),$4,$5,$6 FROM proof_change_candidate_mappings m WHERE m.project_environment_id=2150 RETURNING id,mapping_id
), evidence AS (
    INSERT INTO proof_evidence (organization_id,project_id,project_environment_id,mapping_id,candidate_id,spec_hash,binding_fingerprint,capability_fingerprint,kind,digest,source_identifier,observed_at)
    SELECT 10,11,2150,mapping_id,id,$5,$7,$8,'validation',$4,$2,$9 FROM candidate RETURNING id,mapping_id,candidate_id
)
INSERT INTO proof_receipts (organization_id,project_id,project_environment_id,mapping_id,candidate_id,evidence_id,slug,receipt_key,spec_hash,binding_fingerprint,capability_fingerprint,compiler_version,policy_version,aggregate_verdict,receipt,created_at,retain_until)
SELECT 10,11,2150,mapping_id,candidate_id,id,$1,$2,$5,$7,$8,'fixture-compiler','fixture-policy','unverified',$10,$9,$11 FROM evidence;`,
			receipt.ID, receipt.ID.String()+"-key", receipt.Candidate.ChangeRequestID, "sha256:"+strings.Repeat("a", 64),
			spec, canonical, binding, capability, now, raw, receipt.RetainUntil)
		require.NoError(t, err)
	}
}
