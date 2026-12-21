package e2e

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
)

func checkProofReceiptCatalog(t *testing.T, db *pgxpool.Pool, user, machine, native string, request func(*testing.T, string, string, string, string, int) string, call func(string, string, string, int) string) {
	t.Helper()
	const path = "/organizations/first/projects/visible/environments/catalog-qa/proof-receipts"
	const receiptPath = path + "/delegated-proof"
	const getTool, listTool = "get_proof_receipt", "list_proof_receipts"
	const getArgs = `{"path":{"project_slug":"visible","environment_slug":"catalog-qa","receipt_slug":"delegated-proof"}}`
	const listArgs = `{"path":{"project_slug":"visible","environment_slug":"catalog-qa"},"query":{"limit":1e0}}`
	exec := func(statement string, args ...any) {
		t.Helper()
		_, err := db.Exec(t.Context(), statement, args...)
		require.NoError(t, err)
	}
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(t.Context()), `
DELETE FROM authorization_scoped_grants WHERE role_id IN (191,192);
DELETE FROM roles WHERE id IN (191,192);
DELETE FROM proof_change_candidate_mappings WHERE data_source_id IN (191,192);
DELETE FROM data_sources WHERE id IN (191,192,193);
DELETE FROM credentials WHERE id IN (191,192,193);
`)
		require.NoError(t, err)
	})
	exec(`
INSERT INTO credentials (id,organization_id,slug,kind,status,encrypted_payload)
VALUES (191,10,'receipt-first-key','static_secret','active','synthetic-test-bytes'::bytea),
       (192,10,'receipt-second-key','static_secret','active','synthetic-test-bytes'::bytea),
       (193,10,'receipt-replacement-key','static_secret','active','synthetic-test-bytes'::bytea);
INSERT INTO data_sources (id,organization_id,credential_id,slug,name,type,config,is_active)
VALUES (191,10,191,'proof-repository','Synthetic source','github','{"repository":{"id":"42"}}',true),
       (192,10,192,'proof-second-repository','Second synthetic source','github','{"repository":{"id":"42"}}',true);
INSERT INTO roles (id,organization_id,name,slug) VALUES
    (191,10,'Proof receipt reader','proof-receipt-reader'),(192,10,'Proof repository reader','proof-receipt-source-reader');
INSERT INTO permissions (resource,action) VALUES ('pipelines','read'),('datasources','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 191,id FROM permissions WHERE (resource,action)=('pipelines','read')
UNION ALL SELECT 192,id FROM permissions WHERE (resource,action)=('datasources','read');
`)
	for _, row := range []struct {
		id       slug.Slug
		source   slug.Slug
		sourceID int
		created  time.Time
	}{
		{"delegated-proof", "proof-repository", 191, time.Now().UTC().Truncate(time.Microsecond)},
		{"second-proof", "proof-second-repository", 192, time.Now().UTC().Add(-time.Hour).Truncate(time.Microsecond)},
	} {
		fingerprint := "sha256:" + strings.Repeat("a", 64)
		spec := "sha256:" + strings.Repeat("b", 64)
		receipt := model.ProofReceipt{
			ID: row.id, SchemaVersion: model.ProofReceiptSchemaVersion, CreatedAt: row.created, RetainUntil: row.created.Add(2 * time.Hour),
			Candidate: model.ProofCandidateIdentity{
				OrganizationSlug: "first", ProjectSlug: "visible", EnvironmentSlug: "catalog-qa", ProviderConnectionSlug: row.source,
				RepositoryID: "42", ChangeRequestID: "7", HeadSHA: strings.Repeat("a", 40), TargetRef: "refs/heads/main",
				PipelinePath: "pipelines/" + row.id.String() + ".json", SpecHash: spec, BindingFingerprint: fingerprint, CapabilityFingerprint: fingerprint,
				CompilerVersion: "proof-preview-compiler-v3", PolicyVersion: "proof-preview-policy-v1",
			},
			Claims: []model.ProofClaim{
				{
					Identity:    model.ProofClaimIdentity{Family: model.ProofClaimFamilySourceIdentity, PipelineVersionHash: spec, SemanticPath: "/steps/read/source"},
					Description: "fixture-private-claim-description", RequiredEvidenceLevel: model.ProofEvidenceLevelStatic, Verdict: model.ProofVerdictUnverified,
					Diagnostics: []model.ProofDiagnostic{{Code: "proof.synthetic", Summary: "fixture-private-diagnostic", Remediation: "Inspect this fixture"}},
				},
				{
					Identity:    model.ProofClaimIdentity{Family: model.ProofClaimFamilyFieldsTypes, PipelineVersionHash: spec, SemanticPath: "/steps/read/odcs/contracts/fixture-private-contract"},
					Description: "Fixture ODCS contract", RequiredEvidenceLevel: model.ProofEvidenceLevelStatic, Verdict: model.ProofVerdictUnverified,
				},
			},
		}
		receipt.AggregateVerdict = model.AggregateProofVerdict(receipt.Claims)
		require.NoError(t, receipt.Validate())
		raw, err := json.Marshal(receipt)
		require.NoError(t, err)
		exec(`
WITH mapping AS (
    INSERT INTO proof_change_candidate_mappings (organization_id,project_id,project_environment_id,data_source_id,provider,provider_connection_id,repository_id,target_ref,pipeline_path)
    VALUES (10,11,71,$1,'github','42','42','refs/heads/main',$2) RETURNING id
), candidate AS (
    INSERT INTO proof_change_candidates (organization_id,mapping_id,slug,candidate_key,change_request_id,source_ref,head_sha,source_sha256,spec_hash,canonical_spec)
    SELECT 10,id,$3,$4,'7','feature',$5,$6,$7,'{}' FROM mapping RETURNING id, mapping_id
), evidence AS (
    INSERT INTO proof_evidence (organization_id,project_id,project_environment_id,mapping_id,candidate_id,spec_hash,binding_fingerprint,capability_fingerprint,kind,digest,source_identifier,observed_at)
    SELECT 10,11,71,mapping_id,id,$7,$6,$6,'validation',$6,$4,$9 FROM candidate RETURNING id, mapping_id, candidate_id
)
INSERT INTO proof_receipts (organization_id,project_id,project_environment_id,mapping_id,candidate_id,evidence_id,slug,receipt_key,spec_hash,binding_fingerprint,capability_fingerprint,compiler_version,policy_version,aggregate_verdict,receipt,created_at,retain_until)
SELECT 10,11,71,mapping_id,candidate_id,id,$3,$4,$7,$6,$6,'proof-preview-compiler-v3','proof-preview-policy-v1','unverified',$8,$9,$10 FROM evidence;
`, row.sourceID, receipt.Candidate.PipelinePath, row.id, row.id.String()+"-key", receipt.Candidate.HeadSHA, fingerprint, spec, raw, receipt.CreatedAt, receipt.RetainUntil)
	}
	exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10,principal.member,principal.key,191,'resource','proof_receipts',r.id
FROM proof_receipts r CROSS JOIN (VALUES (19,NULL::bigint),(NULL::integer,15)) principal(member,key)
WHERE r.organization_id=10 AND r.slug='delegated-proof';
`)
	for _, token := range []string{user, machine} {
		request(t, http.MethodGet, receiptPath, token, "", http.StatusForbidden)
		request(t, http.MethodGet, path, token, "", http.StatusForbidden)
		require.Contains(t, call(token, getTool, getArgs, http.StatusOK), "AUTH_FORBIDDEN")
		require.Contains(t, call(token, listTool, listArgs, http.StatusOK), "AUTH_FORBIDDEN")
	}
	exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,192,'resource','datasources',191),(10,NULL,15,192,'resource','datasources',191),
       (10,19,NULL,191,'resource','project_environments',71),(10,NULL,15,191,'resource','project_environments',71);
`)
	for _, subject := range []struct{ token, actorType, actorSlug string }{
		{user, "user", "member"}, {machine, "api_key", "worker"},
	} {
		token := subject.token
		result := request(t, http.MethodGet, receiptPath, token, "", http.StatusOK)
		require.JSONEq(t, result, mcpStructuredResult(t, call(token, getTool, getArgs, http.StatusOK)))
		var audited int
		require.NoError(t, db.QueryRow(t.Context(), `
SELECT count(*) FROM events
WHERE organization_id=10 AND event_class='security_audit' AND action='read'
AND metadata->>'accepted'='true' AND metadata->>'proof_receipt_slug'='delegated-proof'
AND actor_type=$1 AND actor_slug=$2`, subject.actorType, subject.actorSlug).Scan(&audited))
		require.Equal(t, 2, audited)
		require.Contains(t, result, `"aggregate_verdict":"unverified"`)
		require.Contains(t, result, `"provider_connection_slug":"proof-repository"`)
		require.Contains(t, result, "/steps/read/source")
		require.NotContains(t, result, "fixture-private")
		require.NotContains(t, result, "second-proof")
		request(t, http.MethodGet, path+"/second-proof", token, "", http.StatusForbidden)
		request(t, http.MethodGet, path, token, "", http.StatusForbidden)
		require.Contains(t, call(token, listTool, listArgs, http.StatusOK), "AUTH_FORBIDDEN")
		request(t, http.MethodGet, strings.Replace(receiptPath, "/first/", "/second/", 1), token, "", http.StatusUnauthorized)
	}
	exec(`
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,192,'organization','organizations',10),(10,NULL,15,192,'organization','organizations',10);
`)
	for _, token := range []string{user, machine} {
		list := request(t, http.MethodGet, path+"?limit=1", token, "", http.StatusOK)
		require.Contains(t, list, "delegated-proof")
		require.Contains(t, list, `"has_more":true`)
		require.NotContains(t, list, "fixture-private")
		require.JSONEq(t, list, mcpStructuredResult(t, call(token, listTool, listArgs, http.StatusOK)))
	}
	t.Run("audit failure withholds the receipt and list", func(t *testing.T) {
		exec(`
CREATE FUNCTION reject_proof_receipt_audit() RETURNS trigger LANGUAGE plpgsql
AS $$ BEGIN RAISE EXCEPTION 'synthetic proof receipt audit failure'; END; $$;
CREATE TRIGGER reject_proof_receipt_audit BEFORE INSERT ON events FOR EACH ROW
WHEN (NEW.metadata->>'proof_receipt_slug' = 'delegated-proof') EXECUTE FUNCTION reject_proof_receipt_audit();
`)
		t.Cleanup(func() {
			_, err := db.Exec(context.WithoutCancel(t.Context()), `DROP TRIGGER reject_proof_receipt_audit ON events; DROP FUNCTION reject_proof_receipt_audit()`)
			require.NoError(t, err)
		})
		for _, token := range []string{user, machine} {
			for _, entry := range []struct{ path, tool, args string }{
				{receiptPath, getTool, getArgs},
				{path + "?limit=1", listTool, listArgs},
			} {
				response := request(t, http.MethodGet, entry.path, token, "", http.StatusServiceUnavailable)
				require.Contains(t, response, "PROOF_OBSERVATION_AUDIT_UNAVAILABLE")
				require.NotContains(t, response, "proof-repository")
				response = call(token, entry.tool, entry.args, http.StatusOK)
				require.Contains(t, response, "PROOF_OBSERVATION_AUDIT_UNAVAILABLE")
				require.NotContains(t, response, "structuredContent")
				require.NotContains(t, response, "proof-repository")
			}
		}
	})
	exec(`UPDATE data_sources SET config='{"repository":{"id":"77"}}' WHERE id=191;`)
	for _, token := range []string{user, machine} {
		request(t, http.MethodGet, receiptPath, token, "", http.StatusForbidden)
		require.Contains(t, call(token, getTool, getArgs, http.StatusOK), "AUTH_FORBIDDEN")
		require.NotContains(t, request(t, http.MethodGet, path, token, "", http.StatusOK), "delegated-proof")
	}
	exec(`UPDATE data_sources SET deleted_at=now() WHERE id=191`)
	const replacement = `INSERT INTO data_sources (id,organization_id,credential_id,slug,name,type,config)
VALUES (193,10,193,$1,'Replacement source','github','{"repository":{"id":"42"}}')`
	_, err := db.Exec(t.Context(), replacement, "proof-repository")
	require.True(t, postgres.IsUniqueViolation(err, "data_sources_organization_id_slug_key"), "%v", err)
	exec(replacement, "replacement-proof-repository")
	for _, token := range []string{user, machine} {
		request(t, http.MethodGet, receiptPath, token, "", http.StatusForbidden)
		require.Contains(t, call(token, getTool, getArgs, http.StatusOK), "AUTH_FORBIDDEN")
		later := request(t, http.MethodGet, path+"?limit=1", token, "", http.StatusOK)
		require.Contains(t, later, "second-proof")
		require.Contains(t, later, `"has_more":false`)
		require.NotContains(t, later, "delegated-proof")
		require.JSONEq(t, later, mcpStructuredResult(t, call(token, listTool, listArgs, http.StatusOK)))
	}
	nativeResult := request(t, http.MethodGet, receiptPath, native, "", http.StatusOK)
	require.Contains(t, nativeResult, "fixture-private-diagnostic")
	require.Contains(t, nativeResult, "fixture-private-contract")
}
