package e2e

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelinevalidate "github.com/Braidplane/braidplane-core/pkg/pipeline/validate"
	"github.com/Braidplane/braidplane-core/pkg/proofidentity"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/compiledplans"
	"github.com/Braidplane/braidplane-core/postgres/deploymentresolutions"
	"github.com/Braidplane/braidplane-core/postgres/proofreceipts"
	"github.com/Braidplane/braidplane-core/service/proofreceiptsvc"
)

type proofRetentionLocker struct {
	postgres.SessionLocker
	failRelease bool
}

func (l *proofRetentionLocker) WithLock(ctx context.Context, key string, execute func(context.Context) error) (bool, error) {
	acquired, err := l.SessionLocker.WithLock(ctx, key, execute)
	if acquired && err == nil && l.failRelease {
		return true, xerror.Unexpected().Detail("synthetic retention lock cleanup error")
	}
	return acquired, err
}

const (
	nativeProofPreviewToken       = "native-proof-preview-fixture"
	browserProofPreviewToken      = "browser-proof-preview-fixture"
	otherBrowserProofPreviewToken = "other-browser-proof-preview-fixture"
)

func checkOperationalProofReceipt(t *testing.T, db *pgxpool.Pool, bindings proofreceiptsvc.BindingResolver, observations *proofreceiptsvc.LiveCompiler, audit *proofReadAudit, locks *proofRetentionLocker, user, readOnly, machine string,
	request func(*testing.T, string, string, string, string, int) string, call, legacyCall mcpFixtureCall,
) {
	t.Helper()
	const tool = "compile_operational_proof_receipt"
	const path = "/organizations/first/projects/proof-preview/environments/proof-preview-qa/proof-operational-receipts"
	const bodyPath = `{"path":{"project_slug":"proof-preview","environment_slug":"proof-preview-qa"},"body":`
	seedOperationalProofInputs(t, db, audit)
	selection := seedOperationalProofCheck(t, db, bindings)
	t.Run("preview is authorized without queuing an observation or returning its native token", func(t *testing.T) {
		checkProofObservationPreview(t, db, observations, user, readOnly, machine, request, call, legacyCall)
	})
	raw, err := json.Marshal(struct {
		Source    slug.Slug                       `json:"source_receipt_id"`
		Selection model.ProofOperationalSelection `json:"selection"`
	}{"preview-static-receipt", selection})
	require.NoError(t, err)
	body, args := string(raw), bodyPath+string(raw)+"}"
	grant := func(kind, targetSlug string) {
		t.Helper()
		switch kind {
		case "proof_receipts":
			_, err := db.Exec(t.Context(), `INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
SELECT 10,19,3760,'resource','proof_receipts',id FROM proof_receipts WHERE project_id=3760 AND slug=$1`, targetSlug)
			require.NoError(t, err)
		case "runs":
			_, err := db.Exec(t.Context(), `INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
SELECT 10,19,3760,'resource','runs',id FROM pipeline_runs WHERE project_id=3760 AND run_slug=$1`, targetSlug)
			require.NoError(t, err)
		}
	}
	count := func(want int) {
		t.Helper()
		var got int
		require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM proof_receipts WHERE project_id=3760 AND receipt ? 'operational'`).Scan(&got))
		require.Equal(t, want, got)
	}
	for _, token := range []string{readOnly, machine, user} {
		require.Contains(t, call(token, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
		request(t, http.MethodPost, path, token, body, http.StatusForbidden)
	}
	grant("proof_receipts", "preview-static-receipt")
	require.Contains(t, call(user, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
	request(t, http.MethodPost, path, user, body, http.StatusForbidden)
	grant("runs", "preview-operational-run")
	_, err = db.Exec(t.Context(), `DELETE FROM authorization_scoped_grants WHERE role_id=3763`)
	require.NoError(t, err)
	require.Contains(t, call(user, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
	_, err = db.Exec(t.Context(), `INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
VALUES (10,19,3763,'resource','queries',3760)`)
	require.NoError(t, err)
	request(t, http.MethodPost, strings.Replace(path, "/first/", "/second/", 1), user, body, http.StatusUnauthorized)
	require.Contains(t, call(user, tool, strings.Replace(args, "proof-preview-qa", "proof-preview-sibling", 1), http.StatusOK), "AUTH_FORBIDDEN")
	require.Contains(t, call(user, tool, strings.Replace(args, selection.CheckID, strings.Repeat("a", 64), 1), http.StatusOK), "NOT_FOUND")
	require.Contains(t, call(user, tool, strings.Replace(args, selection.ProjectionDigest, strings.Repeat("a", 64), 1), http.StatusOK), "AUTH_FORBIDDEN")
	count(0)
	requireMCPErrorCode(t, call(readOnly, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
	request(t, http.MethodPost, path, readOnly, body, http.StatusForbidden)
	count(0)
	retention, err := db.Begin(t.Context())
	require.NoError(t, err)
	defer func() { _ = retention.Rollback(context.WithoutCancel(t.Context())) }()
	_, err = retention.Exec(t.Context(), "SELECT pg_advisory_xact_lock(hashtextextended('proof-retention:first',0))")
	require.NoError(t, err)
	requireMCPErrorCode(t, call(user, tool, args, http.StatusOK), "PROOF_RETENTION_BUSY")
	request(t, http.MethodPost, path, user, body, http.StatusServiceUnavailable)
	count(0)
	require.NoError(t, retention.Rollback(t.Context()))
	audit.unavailable = true
	require.Contains(t, call(user, tool, args, http.StatusOK), "PROOF_OBSERVATION_AUDIT_UNAVAILABLE")
	audit.unavailable = false
	count(0)

	auditCounts := func() (int, int) {
		t.Helper()
		var accepted, rejected int
		require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FILTER (WHERE metadata->>'accepted'='true'),
    count(*) FILTER (WHERE metadata->>'accepted'='false') FROM events
WHERE organization_id=10 AND entity_slug='proof-preview-qa' AND action='create' AND metadata->>'policy_version'=$1`,
			proofreceiptsvc.OperationalPolicyVersion).Scan(&accepted, &rejected))
		return accepted, rejected
	}
	accepted, rejected := auditCounts()
	locks.failRelease = true
	result := mcpStructuredResult(t, call(user, tool, args, http.StatusOK))
	locks.failRelease = false
	afterAccepted, afterRejected := auditCounts()
	require.Equal(t, accepted+1, afterAccepted)
	require.Equal(t, rejected, afterRejected)
	require.JSONEq(t, result, request(t, http.MethodPost, path, user, body, http.StatusOK))
	decimal := strings.Replace(args, `"attempt":1`, `"attempt":1.0`, 1)
	require.NotEqual(t, args, decimal)
	require.JSONEq(t, result, mcpStructuredResult(t, legacyCall(user, tool, decimal, http.StatusOK)))
	var receipt api.ProofReceipt
	require.NoError(t, json.Unmarshal([]byte(result), &receipt))
	require.Equal(t, api.ProofVerdict("passed"), receipt.AggregateVerdict)
	require.Len(t, receipt.Claims, 1)
	require.NotNil(t, receipt.Operational)
	require.Equal(t, "preview-static-receipt", receipt.Operational.SourceReceiptId)
	require.Equal(t, selection.CheckID, receipt.Operational.Selection.CheckId)
	require.Equal(t, selection.Run.String(), receipt.Operational.Selection.Run)
	require.Nil(t, receipt.OperationalEvidenceStatus)
	require.Nil(t, receipt.OperationalCurrentVerdict)
	require.NotContains(t, result, "synthetic-private")
	count(1)
	var published bool
	require.NoError(t, db.QueryRow(t.Context(), `SELECT EXISTS (SELECT 1 FROM river_job WHERE kind='proof_publication' AND args->>'receipt'=$1)`, receipt.Id).Scan(&published))
	require.False(t, published)
	var originalCapture bool
	require.NoError(t, db.QueryRow(t.Context(), `SELECT receipt ? 'operational' FROM proof_receipts WHERE project_id=3760 AND slug='preview-static-receipt'`).Scan(&originalCapture))
	require.False(t, originalCapture)
	_, err = db.Exec(t.Context(), `UPDATE data_sources SET config='{"repository":{"id":"376098"}}' WHERE id=3760`)
	require.NoError(t, err)
	require.Contains(t, call(user, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
	count(1)
	retention, err = db.Begin(t.Context())
	require.NoError(t, err)
	_, err = retention.Exec(t.Context(), "SELECT pg_advisory_xact_lock(hashtextextended('proof-retention:first',0))")
	require.NoError(t, err)
	_, err = retention.Exec(t.Context(), `UPDATE data_sources SET config='{"repository":{"id":"376099"}}' WHERE id=3760`)
	require.NoError(t, err)
	_, err = retention.Exec(t.Context(), "DELETE FROM proof_receipts WHERE project_id=3760 AND slug='preview-static-receipt'")
	require.NoError(t, err)
	require.NoError(t, retention.Commit(t.Context()))
	response := call(user, tool, args, http.StatusOK)
	require.Contains(t, response, `"isError":true`)
	require.NotContains(t, response, receipt.Id)
	count(1)
}

func checkProofObservationPreview(t *testing.T, db *pgxpool.Pool, observations *proofreceiptsvc.LiveCompiler, user, readOnly, machine string,
	request func(*testing.T, string, string, string, string, int) string, modern, legacy mcpFixtureCall,
) {
	t.Helper()
	ctx := t.Context()
	scope := proofreceiptsvc.ObservationScope{Organization: "first", Project: "proof-preview", Environment: "proof-preview-qa"}
	_, err := observations.SetObservationPolicy(ctx, scope, "member", proofreceiptsvc.ObservationPolicySettings{
		Enabled: true, TimeoutSeconds: 5, EvidenceTTLSeconds: 300, MaxRequests: 8, MaxRows: 100, MaxBytes: 4096,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(ctx), `DELETE FROM proof_observation_policies WHERE project_environment_id=3760`)
		require.NoError(t, err)
	})
	_, err = db.Exec(ctx, `
INSERT INTO users (id,slug,email,role,verified_at) VALUES (3759,'other-proof-reviewer','other-proof-reviewer@example.test','user',now());
INSERT INTO organization_members (id,organization_id,user_id,role_id) VALUES (3759,10,3759,13);
INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
VALUES (10,3759,3760,'resource','project_environments',3760), (10,3759,3761,'organization','organizations',10),
       (10,3759,3762,'resource','project_environments',3760);`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(ctx), `DELETE FROM authorization_scoped_grants WHERE member_id=3759;
DELETE FROM organization_members WHERE id=3759;
DELETE FROM users WHERE id=3759;`)
		require.NoError(t, err)
	})

	const tool = "preview_proof_observation"
	const path = "/organizations/first/projects/proof-preview/environments/proof-preview-qa/proof-observation-previews"
	const body = `{"candidate_slug":"preview-candidate","step_slug":"extract","target":{"connector_type":"postgres","host":"preview-source.example.test","port":5432,"database":"warehouse","schema":"public","table":"orders"}}`
	const args = `{"path":{"project_slug":"proof-preview","environment_slug":"proof-preview-qa"},"body":` + body + "}"
	for _, caller := range []mcpFixtureCall{modern, legacy} {
		requireMCPErrorCode(t, caller(readOnly, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
		requireMCPErrorCode(t, caller(machine, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
	}
	request(t, http.MethodPost, path, user, body, http.StatusForbidden)

	native := request(t, http.MethodPost, path, nativeProofPreviewToken, body, http.StatusOK)
	require.Contains(t, native, `"intent_token":`)
	const reviewPath = "/organizations/first/projects/proof-preview/environments/proof-preview-qa/proof-observation-reviews/"
	const browserPrefix = "https://api.example.test/orgs/first/projects/proof-preview/environments/proof-preview-qa/proof-observation-reviews/"
	var reviewed []string
	for _, caller := range []mcpFixtureCall{modern, legacy} {
		result := mcpStructuredResult(t, caller(user, tool, args, http.StatusOK))
		require.NotContains(t, result, "intent_token")
		require.Contains(t, result, `"operation":"postgres.table_metadata"`)
		require.Contains(t, result, `"data_source_slug":"preview-source"`)
		require.Contains(t, result, `"request_digest":"sha256:`)
		var preview struct {
			api.ProofObservationPreviewMetadata
			ReviewURL string `json:"review_url"`
		}
		require.NoError(t, json.Unmarshal([]byte(result), &preview))
		locator, ok := strings.CutPrefix(preview.ReviewURL, browserPrefix)
		require.True(t, ok, preview.ReviewURL)
		require.Regexp(t, `^observation-[a-z0-9]{24}$`, locator)
		reviewed = append(reviewed, locator)
		endpoint := reviewPath + locator
		opened := request(t, http.MethodGet, endpoint, browserProofPreviewToken, "", http.StatusOK)
		expected, err := json.Marshal(preview.ProofObservationPreviewMetadata)
		require.NoError(t, err)
		require.JSONEq(t, string(expected), opened)
		request(t, http.MethodGet, endpoint, otherBrowserProofPreviewToken, "", http.StatusNotFound)
		request(t, http.MethodPost, endpoint, nativeProofPreviewToken, "", http.StatusForbidden)
	}
	var jobs int
	require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM proof_observation_jobs WHERE project_id=3760`).Scan(&jobs))
	require.Zero(t, jobs)
	_, err = db.Exec(ctx, `DELETE FROM authorization_scoped_grants WHERE member_id=19 AND role_id=3763`)
	require.NoError(t, err)
	for _, caller := range []mcpFixtureCall{modern, legacy} {
		requireMCPErrorCode(t, caller(user, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
	}
	request(t, http.MethodPost, reviewPath+reviewed[0], browserProofPreviewToken, "", http.StatusForbidden)
	_, err = db.Exec(ctx, `INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
		VALUES (10,19,3763,'resource','queries',3760)`)
	require.NoError(t, err)
	confirmed := request(t, http.MethodPost, reviewPath+reviewed[0], browserProofPreviewToken, "", http.StatusOK)
	require.Contains(t, confirmed, `"slug":"`+reviewed[0]+`"`)
	require.JSONEq(t, confirmed, request(t, http.MethodPost, reviewPath+reviewed[0], browserProofPreviewToken, "", http.StatusOK))
	_, err = db.Exec(ctx, `UPDATE proof_observation_reviews SET expires_at=clock_timestamp() WHERE organization_id=10 AND slug=$1`, reviewed[1])
	require.NoError(t, err)
	request(t, http.MethodPost, reviewPath+reviewed[1], browserProofPreviewToken, "", http.StatusNotFound)
	_, err = db.Exec(ctx, `DELETE FROM authorization_scoped_grants WHERE member_id=19 AND role_id=3761`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(ctx), `INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
			VALUES (10,19,3761,'organization','organizations',10)`)
		require.NoError(t, err)
	})
	requireMCPErrorCode(t, modern(user, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
	require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM proof_observation_jobs WHERE project_id=3760`).Scan(&jobs))
	require.Equal(t, 1, jobs)
}

func seedOperationalProofInputs(t *testing.T, db *pgxpool.Pool, audit *proofReadAudit) {
	t.Helper()
	const spec = `{"metadata":{"slug":"preview-pipeline","name":"Preview pipeline"},"steps":[{"kind":"query","slug":"extract","query":{"data_source_ref":"source","operation_type":"sql","operation_ref":"preview-read-table"}}]}`
	exec := func(statement string, args ...any) {
		t.Helper()
		_, err := db.Exec(t.Context(), statement, args...)
		require.NoError(t, err)
	}
	t.Cleanup(func() {
		audit.unavailable = false
		_, err := db.Exec(context.WithoutCancel(t.Context()), `
DELETE FROM authorization_scoped_grants WHERE role_id BETWEEN 3760 AND 3763;
DELETE FROM roles WHERE id BETWEEN 3760 AND 3763;
DELETE FROM events WHERE organization_id=10 AND entity_slug IN ('proof-preview-qa','proof-preview-sibling') AND slug LIKE 'evt-proof-observation-%';
DELETE FROM proof_receipts WHERE project_id=3760;
DELETE FROM proof_evidence WHERE project_id=3760;
DELETE FROM proof_change_candidate_mappings WHERE project_id=3760;
DELETE FROM projects WHERE id=3760;
DELETE FROM environments WHERE id IN (3760,3761);
DELETE FROM data_sources WHERE id IN (3760,3761);
DELETE FROM credentials WHERE id IN (3760,3761);
DELETE FROM github_app_repositories WHERE installation_id=3760;
DELETE FROM github_app_installations WHERE id=3760;`)
		require.NoError(t, err)
	})
	exec(`
INSERT INTO credentials (id,organization_id,slug,kind,credential_type,status,encrypted_payload) VALUES
 (3760,10,'preview-repository-credential','static_secret','git','active','synthetic-private-preview-git'::bytea),
 (3761,10,'preview-source-credential','static_secret','postgres','active','synthetic-private-preview-warehouse'::bytea);
INSERT INTO data_sources (id,organization_id,credential_id,slug,name,type,config,is_active,proof_enabled) VALUES
 (3760,10,3760,'preview-repository','Preview repository','github','{"repository":{"id":"376099"}}',true,true),
 (3761,10,3761,'preview-source','Preview source','postgres','{"host":"preview-source.example.test","port":5432,"database":"warehouse","ssl_mode":"verify-full"}',true,false);
INSERT INTO github_app_installations (id,organization_id,installation_id,account_id,account_login,account_type,repository_selection)
 VALUES (3760,10,376055,376088,'preview-fixture','Organization','selected');
INSERT INTO github_app_repositories (organization_id,installation_id,repository_id,full_name,owner_login,name)
 VALUES (10,3760,376099,'preview-fixture/pipelines','preview-fixture','pipelines');
INSERT INTO projects (id,organization_id,slug,name,pipeline_backend_data_source_id,pipeline_backend_repo,pipeline_backend_tracked_branch,pipeline_backend_pipeline_dir)
 VALUES (3760,10,'proof-preview','Preview project',3760,'https://github.com/preview-fixture/pipelines','main','pipelines');
INSERT INTO environments (id,organization_id,slug,name) VALUES
 (3760,10,'proof-preview-qa','Preview QA'),(3761,10,'proof-preview-sibling','Preview sibling');
INSERT INTO project_environments (id,organization_id,project_id,environment_id) VALUES (3760,10,3760,3760),(3761,10,3760,3761);
INSERT INTO roles (id,organization_id,name,slug) VALUES
 (3760,10,'Preview operator','preview-operator'),(3761,10,'Preview source reader','preview-source-reader'),
 (3762,10,'Preview environment reader','preview-environment-reader'),(3763,10,'Preview query reader','preview-query-reader');
INSERT INTO permissions (resource,action) VALUES ('pipelines','execute'),('pipelines','read'),('datasources','read'),('environments','read'),('queries','read')
 ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 3760,id FROM permissions WHERE resource='pipelines' AND action IN ('execute','read')
 UNION ALL SELECT 3761,id FROM permissions WHERE (resource,action)=('datasources','read')
 UNION ALL SELECT 3762,id FROM permissions WHERE (resource,action)=('environments','read')
 UNION ALL SELECT 3763,id FROM permissions WHERE (resource,action)=('queries','read');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id) VALUES
 (10,19,NULL,3760,'resource','project_environments',3760),(10,NULL,15,3760,'resource','project_environments',3760),
 (10,19,NULL,3761,'organization','organizations',10),(10,NULL,15,3761,'organization','organizations',10);
`)
	exec(`INSERT INTO pipeline_specs (id,project_id,slug,name,spec_jsonb,source_path,source_ref,last_applied_commit)
 VALUES (3760,3760,'preview-pipeline','Preview pipeline',$1::jsonb,'pipelines/preview.json','refs/heads/main',repeat('a',40))`, spec)
	exec(`
INSERT INTO data_source_refs (id,slug,name,data_source_type,required_capabilities,pipeline_spec_id)
 VALUES (3760,'source','Saved source','postgres',ARRAY['pipeline_source'],3760);
INSERT INTO data_source_bindings (project_environment_id,data_source_ref_id,data_source_id,organization_id,project_id,pipeline_spec_id)
 VALUES (3760,3760,3761,10,3760,3760);
INSERT INTO queries (id,data_source_id,slug,name,data)
 VALUES (3760,3761,'preview-read-table','Preview query',jsonb_build_object('statement','{"type":"postgres","sql":"SELECT id FROM public.orders"}'::text));
WITH mapping AS (
 INSERT INTO proof_change_candidate_mappings (organization_id,project_id,project_environment_id,data_source_id,provider,provider_connection_id,repository_id,target_ref,pipeline_path)
 VALUES (10,3760,3760,3760,'github','376055','376099','refs/heads/main','pipelines/preview.json') RETURNING id
)
INSERT INTO proof_change_candidates (organization_id,mapping_id,slug,candidate_key,change_request_id,source_ref,head_sha,source_sha256,spec_hash,canonical_spec)
 SELECT 10,id,'preview-candidate','delegated-preview-fixture','1','refs/heads/preview',repeat('b',40),'sha256:'||repeat('a',64),'sha256:'||repeat('b',64),
 (SELECT convert_to(spec_jsonb::text,'UTF8') FROM pipeline_specs WHERE id=3760) FROM mapping;
`)
	exec(`INSERT INTO authorization_scoped_grants (organization_id,member_id,role_id,scope,target_kind,target_id)
VALUES (10,19,3762,'resource','project_environments',3760), (10,19,3763,'resource','queries',3760)`)
}

func seedOperationalProofCheck(t *testing.T, db *pgxpool.Pool, bindings proofreceiptsvc.BindingResolver) model.ProofOperationalSelection {
	t.Helper()
	ctx := t.Context()
	const org, project, env, pipeline = "first", "proof-preview", "proof-preview-qa", "preview-pipeline"
	repo := proofreceipts.New()
	target, err := repo.FindCandidateTarget(ctx, db, org, "preview-candidate")
	require.NoError(t, err)
	authored, err := pipelinevalidate.Load(target.PipelinePath, target.CanonicalSpec)
	require.NoError(t, err)
	resolved, err := bindings.ResolvePipelineDataSourceRefs(ctx, org, project, env, authored)
	require.NoError(t, err)
	require.Len(t, resolved.Resolutions, 1)
	binding, err := proofidentity.BindingFingerprint(resolved.Resolutions)
	require.NoError(t, err)
	capability, err := proofidentity.CapabilityFingerprint(authored, resolved.Resolutions)
	require.NoError(t, err)
	raw, compiledDigest, err := contractplan.Compile(contractplan.Input{
		Source:   contractplan.Source{Commit: target.HeadSHA, Path: target.PipelinePath},
		Authored: target.CanonicalSpec,
		Operations: []contractplan.Operation{{
			Step: "extract", Role: "query", DataSource: "source", Slug: "preview-read-table", Revision: "fixture-revision",
			Content: json.RawMessage(`{"data":{"statement":"{\"type\":\"postgres\",\"sql\":\"SELECT id FROM public.orders\"}"},"parameters":[]}`),
		}},
	})
	require.NoError(t, err)
	compiled, err := contractplan.Read(raw, compiledDigest)
	require.NoError(t, err)
	target.SpecHash = "sha256:" + compiled.AuthoredSpecHash
	_, err = db.Exec(ctx, `UPDATE proof_change_candidates SET spec_hash=$1 WHERE id=$2`, target.SpecHash, target.CandidateID)
	require.NoError(t, err)
	executable, err := compiled.RuntimePipeline()
	require.NoError(t, err)
	executable.Steps[0].Query.DataSourceSlug = "preview-source"
	materialized, digest, err := deploymentplan.Encode(deploymentplan.Plan{
		Organization: org, Project: project, Environment: env, TemplateDigest: compiledDigest, CompiledDigest: compiledDigest, CompiledPlan: raw, Pipeline: executable,
		Targets: []deploymentplan.Target{{Step: "extract", Role: "query", Reference: "source", DataSource: "preview-source", ConfigDigest: compiledDigest, BindingRevision: resolved.Resolutions[0].BindingRevision}},
	})
	require.NoError(t, err)
	_, err = compiledplans.NewRepository().Create(ctx, db, org, project, compiledplans.CreateParams{
		PipelineSlug: pipeline, Digest: compiledDigest, AuthoredSpecHash: compiled.AuthoredSpecHash, FormatVersion: compiled.FormatVersion, Materialization: raw,
	})
	require.NoError(t, err)
	_, err = deploymentresolutions.NewRepository().Create(ctx, db, org, project, env, pipeline, compiledDigest, digest, materialized)
	require.NoError(t, err)

	now := time.Now().UTC().Truncate(time.Microsecond)
	started, completed := now.Add(-time.Minute), now.Add(-time.Second)
	candidate := model.ProofCandidateIdentity{
		OrganizationSlug: org, ProjectSlug: project, EnvironmentSlug: env, ProviderConnectionSlug: target.ProviderConnectionSlug,
		RepositoryID: target.RepositoryID, ChangeRequestID: target.ChangeRequestID, HeadSHA: target.HeadSHA, TargetRef: target.TargetRef, PipelinePath: target.PipelinePath,
		SpecHash: target.SpecHash, BindingFingerprint: binding, CapabilityFingerprint: capability,
		CompilerVersion: proofreceiptsvc.CompilerVersion, PolicyVersion: proofreceiptsvc.PolicyVersion,
	}
	level := model.ProofEvidenceLevelStatic
	source, err := model.NewProofReceipt(model.ProofReceipt{
		SchemaVersion: model.ProofReceiptSchemaVersion, ID: "preview-static-receipt", Candidate: candidate, CreatedAt: now, RetainUntil: now.Add(24 * time.Hour),
		Claims: []model.ProofClaim{{
			Identity:    model.ProofClaimIdentity{Family: model.ProofClaimFamilySourceIdentity, PipelineVersionHash: target.SpecHash, SemanticPath: "/steps/extract/source"},
			Description: "synthetic-private-static-claim", RequiredEvidenceLevel: level, ActualEvidenceLevel: &level, ObservedAt: &now,
			Verdict: model.ProofVerdictPassed, Evidence: []model.ProofEvidenceReference{{Kind: model.ProofEvidenceReferenceKindValidation, Digest: compiledDigest}},
		}},
	}, strings.Clone)
	require.NoError(t, err)
	evidence, err := repo.CreateEvidence(ctx, db, target, proofreceipts.EvidenceParams{
		Kind: "validation", Digest: compiledDigest, SourceIdentifier: target.CandidateSlug.String(), BindingFingerprint: binding, CapabilityFingerprint: capability, ObservedAt: now,
	})
	require.NoError(t, err)
	_, err = repo.Create(ctx, db, target, proofreceipts.CreateReceiptParams{EvidenceID: evidence.ID, ReceiptKey: "operational-fixture-static", Receipt: source})
	require.NoError(t, err)

	result := &pipelinerun.CheckEvidence{Rows: 2, DurationMs: 100, BatchScope: "observed_batch_completeness_unknown"}
	resultJSON, err := json.Marshal(result)
	require.NoError(t, err)
	sum := sha256.Sum256(resultJSON)
	check := pipelinerun.StructuralCheck{
		ID: strings.Repeat("c", 64), Step: "extract", Origin: "step", Phase: "producer_output", Declaration: "step/producer_output/orders",
		ProjectionDigest: strings.Repeat("d", 64), Target: "preview-source", AttemptNumber: 1,
		Window:    model.StructuralCheckWindow{Kind: "full", SourceSteps: []slug.Slug{"extract"}},
		Evaluator: "braidplane/structural-runtime/v1", Policy: contractplan.StructuralPolicyID, Status: pipelinerun.CheckStatusPassed, ReasonCode: "conformant",
		StartedAt: &started, CompletedAt: &completed, Evidence: result, EvidenceDigest: hex.EncodeToString(sum[:]),
		CompiledPlanDigest: compiledDigest, DeploymentResolutionDigest: digest,
	}
	const run = "preview-operational-run"
	timeline, err := json.Marshal(pipelinerun.RunTimeline{
		RunSlug: run, PipelineSlug: pipeline, ProjectSlug: project, EnvironmentSlug: env, Status: "failed",
		DeploymentResolutionDigest: digest, StructuralChecks: []pipelinerun.StructuralCheck{check},
	})
	require.NoError(t, err)
	_, err = db.Exec(ctx, `INSERT INTO pipeline_versions (id,project_id,pipeline_slug,spec_jsonb,spec_hash,git_commit_sha) VALUES (3760,3760,'preview-pipeline',$1,$2,$3)`,
		target.CanonicalSpec, compiled.AuthoredSpecHash, target.HeadSHA)
	require.NoError(t, err)
	_, err = db.Exec(ctx, `INSERT INTO pipeline_runs (project_id,project_environment_id,pipeline_version_id,pipeline_version_spec_hash,api_version,pipeline_slug,run_slug,source_environment_slug,status,duration_ms,step_slug,timeline,ended_at,deployment_resolution_digest,source_attempt_number)
VALUES (3760,3760,3760,$1,'braidplane.com/pipeline/v0alpha1','preview-pipeline','preview-operational-run','proof-preview-qa','failed',100,'extract',$2,$3,$4,1)`,
		compiled.AuthoredSpecHash, timeline, completed, digest)
	require.NoError(t, err)
	return model.ProofOperationalSelection{
		CandidateSlug: target.CandidateSlug, Candidate: candidate, Pipeline: pipeline, VersionCommit: target.HeadSHA, Run: run, Attempt: 1,
		CompiledPlanDigest: compiledDigest, DeploymentResolutionDigest: digest, CheckID: check.ID, Step: check.Step,
		Origin: check.Origin, Phase: check.Phase, Declaration: check.Declaration, ProjectionDigest: check.ProjectionDigest, Target: check.Target, Window: check.Window,
		Evaluator: check.Evaluator, EvaluatorPolicy: check.Policy, StartedAt: check.StartedAt, CompletedAt: check.CompletedAt, EvidenceDigest: check.EvidenceDigest,
	}
}
