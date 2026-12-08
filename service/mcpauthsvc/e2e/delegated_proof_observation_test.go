package e2e

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/clock"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/proofevidence"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/postgres/proofobservations"
	"github.com/Braidplane/braidplane-core/postgres/proofreceipts"
	"github.com/Braidplane/braidplane-core/postgres/queries"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/eventrecorder"
	"github.com/Braidplane/braidplane-core/service/proofevidencesvc"
	"github.com/Braidplane/braidplane-core/service/proofreceiptsvc"
)

type unavailableProofExecution struct {
	proofreceiptsvc.PipelineValidator
	proofreceiptsvc.ContractValidator
	proofreceiptsvc.BindingResolver
	proofreceiptsvc.SchemaReader
	proofreceiptsvc.DeploymentReader
	proofreceiptsvc.EnvironmentSecretResolver
	proofreceiptsvc.ReceiptPublicationProducer
	proofevidencesvc.Executor
	proofevidencesvc.ExecutionCredentials
}

type deniedProofReviewCredentials struct{ unavailableProofExecution }

func (deniedProofReviewCredentials) ResolveProofCredential(context.Context, proofevidence.Grant) (credentialssvc.RuntimeCredential, error) {
	return credentialssvc.RuntimeCredential{}, proofevidence.ErrAuthorizationDenied
}

type proofReadAudit struct {
	eventrecorder.Recorder
	unavailable bool
}

func (a *proofReadAudit) Record(ctx context.Context, org slug.Slug, actor model.EventActor, event eventrecorder.Event) (*model.Event, error) {
	if a.unavailable {
		return nil, xerror.Unexpected().Detail("synthetic audit outage")
	}
	return a.Recorder.Record(ctx, org, actor, event)
}

func newProofObservationCatalog(t *testing.T, txm postgres.TransactionManager, locks postgres.SessionLocker, bindings proofreceiptsvc.BindingResolver, secrets proofreceiptsvc.EnvironmentSecretResolver, recorder eventrecorder.Recorder) (*proofreceiptsvc.LiveCompiler, *proofreceiptsvc.OperationalCompiler, *proofReadAudit) {
	t.Helper()
	unused := unavailableProofExecution{}
	audit := &proofReadAudit{Recorder: recorder}
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	ledger, err := proofevidencesvc.NewLedger(txm, proofobservations.New(), cipher, audit)
	require.NoError(t, err)
	coordinator, err := proofevidencesvc.NewCoordinator(ledger, deniedProofReviewCredentials{}, unused)
	require.NoError(t, err)
	base, err := proofreceiptsvc.New(txm, proofreceipts.New(), unused, bindings, unused, unused, secrets, unused, clock.New())
	require.NoError(t, err)
	service, err := proofreceiptsvc.NewLiveCompiler(base, ledger, datasources.New(), queries.New(), coordinator, audit, unused, false)
	require.NoError(t, err)
	operational, err := proofreceiptsvc.NewOperationalCompiler(service, base, proofreceipts.New(), audit)
	require.NoError(t, err)
	return service, operational.WithRetentionSessionLock(locks), audit
}

func checkProofObservationCatalog(t *testing.T, db *pgxpool.Pool, service *proofreceiptsvc.LiveCompiler, audit *proofReadAudit, user, writer, machine, native string, request func(*testing.T, string, string, string, string, int) string, call, legacy func(string, string, string, int) string) {
	t.Helper()
	const environment = "/organizations/first/projects/visible/environments/catalog-qa"
	const policyPath = environment + "/proof-observation-policy"
	const jobPath = environment + "/proof-observations/synthetic-observation"
	const policyTool, jobTool = "get_proof_observation_policy", "get_proof_observation"
	const policyArgs = `{"path":{"project_slug":"visible","environment_slug":"catalog-qa"}}`
	const jobArgs = `{"path":{"project_slug":"visible","environment_slug":"catalog-qa","observation_slug":"synthetic-observation"}}`
	scope := proofreceiptsvc.ObservationScope{Organization: "first", Project: "visible", Environment: "catalog-qa"}
	policy, err := service.SetObservationPolicy(t.Context(), scope, "member", proofreceiptsvc.ObservationPolicySettings{
		Enabled: true, TimeoutSeconds: 5, EvidenceTTLSeconds: 300, MaxRequests: 8, MaxRows: 100, MaxBytes: 4096,
	})
	require.NoError(t, err)
	_, err = db.Exec(t.Context(), `
INSERT INTO credentials (id,organization_id,slug,kind,status,encrypted_payload)
VALUES (162,10,'proof-observation-key','static_secret','active','synthetic-test-bytes'::bytea);
INSERT INTO data_sources (id,organization_id,credential_id,slug,name,type,config,is_active)
VALUES (162,10,162,'proof-observation-source','Synthetic Proof source','git','{}',true);
WITH mapping AS (
    INSERT INTO proof_change_candidate_mappings (organization_id,project_id,project_environment_id,data_source_id,provider,provider_connection_id,repository_id,target_ref,pipeline_path)
    VALUES (10,11,71,162,'github','42','42','main','synthetic-private/path.json') RETURNING id
), candidate AS (
    INSERT INTO proof_change_candidates (organization_id,mapping_id,slug,candidate_key,change_request_id,source_ref,head_sha,source_sha256,spec_hash,canonical_spec)
    SELECT 10,id,'proof-observation-candidate','proof-observation-fixture','1','synthetic-private/ref','head','source','spec','{}' FROM mapping RETURNING id
)
INSERT INTO proof_observation_jobs (organization_id,project_id,project_environment_id,candidate_id,data_source_id,slug,request_digest,request,authorization_decision,target_ciphertext,
    policy_version,worker_identity,connector_type,operation,reserved_requests,reserved_bytes,reserved_rows,reserved_cost,budget_expires_at,deadline_at,evidence_retain_until,metadata_retain_until)
SELECT 10,11,71,candidate.id,162,fixture.slug,'sha256:' || repeat(fixture.digest,64),
    jsonb_build_object('project_slug','visible','environment_slug','catalog-qa','private','synthetic-private-target'),'{}','synthetic-private-ciphertext'::bytea,
    p.version,p.worker_identity,'bigquery','bigquery.table_metadata',1,1024,10,0,now()+interval '1 hour',now()+interval '1 minute',now()+interval '5 minutes',now()+interval '1 day'
FROM candidate CROSS JOIN (VALUES ('synthetic-observation','a'),('sibling-observation','b'),('legacy-observation','c')) AS fixture(slug,digest)
JOIN proof_observation_policies p ON p.project_environment_id=71;
INSERT INTO roles (id,organization_id,name,slug) VALUES (162,10,'Proof reader','proof-observation-reader');
INSERT INTO permissions (resource,action) VALUES ('environments','read'),('pipelines','read') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 162,id FROM permissions WHERE (resource,action) IN (('environments','read'),('pipelines','read'));
`)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(t.Context()), `
DELETE FROM roles WHERE id=162;
DELETE FROM proof_observation_policies WHERE project_environment_id=71;
DELETE FROM proof_change_candidate_mappings WHERE data_source_id=162;
DELETE FROM data_sources WHERE id=162;
DELETE FROM credentials WHERE id=162;
`)
		require.NoError(t, err)
	})
	for _, path := range []string{policyPath, jobPath} {
		request(t, http.MethodGet, path, user, "", http.StatusForbidden)
	}
	require.Contains(t, call(user, policyTool, policyArgs, http.StatusOK), "AUTH_FORBIDDEN")
	require.Contains(t, call(user, jobTool, jobArgs, http.StatusOK), "AUTH_FORBIDDEN")
	var denied int
	require.NoError(t, db.QueryRow(t.Context(), `
SELECT count(*) FROM events WHERE organization_id=10 AND entity_slug='catalog-qa'
AND action='decline' AND actor_type='user' AND actor_slug='member'
AND event_class='security_audit' AND metadata->>'accepted'='false' AND slug LIKE 'evt-proof-observation-%'`).Scan(&denied))
	require.Equal(t, 4, denied)
	_, err = db.Exec(t.Context(), `
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,19,NULL,162,'resource','project_environments',71),(10,NULL,15,162,'resource','project_environments',71);
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10,principal.member,principal.key,162,'resource','proof_observations',j.id
FROM proof_observation_jobs j CROSS JOIN (VALUES (19,NULL::bigint),(NULL::integer,15)) principal(member,key)
WHERE j.organization_id=10 AND j.slug='synthetic-observation';
`)
	require.NoError(t, err)
	expectAcceptedReads := func(want int) {
		t.Helper()
		var auditCount int
		require.NoError(t, db.QueryRow(t.Context(), `
SELECT count(*) FROM events WHERE organization_id=10 AND entity_slug='catalog-qa'
AND action='read' AND actor_type='user' AND actor_slug='member'
AND event_class='security_audit' AND metadata->>'accepted'='true' AND slug LIKE 'evt-proof-observation-%'`).Scan(&auditCount))
		require.Equal(t, want, auditCount)
	}
	expectAcceptedReads(0)
	body := request(t, http.MethodGet, policyPath, user, "", http.StatusOK)
	require.Contains(t, body, policy.Version)
	expectAcceptedReads(1)
	require.JSONEq(t, body, mcpStructuredResult(t, call(user, policyTool, policyArgs, http.StatusOK)))
	job := request(t, http.MethodGet, jobPath, user, "", http.StatusOK)
	require.Contains(t, job, `"state":"pending"`)
	require.Contains(t, job, "sha256:"+strings.Repeat("a", 64))
	require.NotContains(t, job, "synthetic-private")
	require.JSONEq(t, job, mcpStructuredResult(t, call(user, jobTool, jobArgs, http.StatusOK)))
	expectAcceptedReads(4)
	require.Contains(t, call(user, jobTool, strings.Replace(jobArgs, "synthetic-observation", "sibling-observation", 1), http.StatusOK), "AUTH_FORBIDDEN")
	require.Contains(t, call(machine, policyTool, policyArgs, http.StatusOK), "AUTH_FORBIDDEN")
	require.Contains(t, call(machine, jobTool, jobArgs, http.StatusOK), "AUTH_FORBIDDEN")
	request(t, http.MethodGet, environment+"/proof-observations/sibling-observation", user, "", http.StatusForbidden)
	for _, path := range []string{policyPath, jobPath} {
		request(t, http.MethodGet, strings.Replace(path, "/first/", "/second/", 1), user, "", http.StatusUnauthorized)
		request(t, http.MethodGet, strings.Replace(path, "catalog-qa", "catalog-staging", 1), user, "", http.StatusForbidden)
		request(t, http.MethodGet, path, machine, "", http.StatusForbidden)
		request(t, http.MethodGet, path, native, "", http.StatusForbidden)
	}
	expectAcceptedReads(4)
	audit.unavailable = true
	defer func() { audit.unavailable = false }()
	for _, path := range []string{policyPath, jobPath} {
		response := request(t, http.MethodGet, path, user, "", http.StatusServiceUnavailable)
		require.Contains(t, response, "PROOF_OBSERVATION_AUDIT_UNAVAILABLE")
		require.NotContains(t, response, policy.Version)
		require.NotContains(t, response, strings.Repeat("a", 64))
	}
	for _, entry := range [][2]string{{policyTool, policyArgs}, {jobTool, jobArgs}} {
		response := call(user, entry[0], entry[1], http.StatusOK)
		require.Contains(t, response, "PROOF_OBSERVATION_AUDIT_UNAVAILABLE")
		require.NotContains(t, response, "structuredContent")
		require.NotContains(t, response, policy.Version)
		require.NotContains(t, response, strings.Repeat("a", 64))
	}

	audit.unavailable = false
	_, err = db.Exec(t.Context(), `
INSERT INTO permissions (resource,action) VALUES ('pipelines','execute') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 162,id FROM permissions WHERE (resource,action)=('pipelines','execute');
INSERT INTO authorization_scoped_grants (organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id)
SELECT 10,19,NULL,162,'resource','proof_observations',id FROM proof_observation_jobs
WHERE organization_id=10 AND slug='legacy-observation';`)
	require.NoError(t, err)
	const cancelTool = "cancel_proof_observation"
	const cancelPath = jobPath + "/cancel"
	siblingArgs := strings.Replace(jobArgs, "synthetic-observation", "sibling-observation", 1)
	requireMCPErrorCode(t, call(user, cancelTool, jobArgs, http.StatusOK), "AUTH_FORBIDDEN")
	requireMCPErrorCode(t, call(writer, cancelTool, siblingArgs, http.StatusOK), "AUTH_FORBIDDEN")
	requireMCPErrorCode(t, call(machine, cancelTool, jobArgs, http.StatusOK), "AUTH_FORBIDDEN")
	request(t, http.MethodPost, strings.Replace(cancelPath, "/first/", "/second/", 1), writer, "", http.StatusUnauthorized)
	audit.unavailable = true
	requireMCPErrorCode(t, call(writer, cancelTool, jobArgs, http.StatusOK), "PROOF_OBSERVATION_AUDIT_UNAVAILABLE")
	audit.unavailable = false
	var pending bool
	require.NoError(t, db.QueryRow(t.Context(), `SELECT state='pending' AND canceled_at IS NULL
FROM proof_observation_jobs WHERE organization_id=10 AND slug='synthetic-observation'`).Scan(&pending))
	require.True(t, pending, "failed audit must roll back cancellation")
	canceled := mcpStructuredResult(t, call(writer, cancelTool, jobArgs, http.StatusOK))
	require.Contains(t, canceled, `"outcome":"canceled"`)
	require.NotContains(t, canceled, "synthetic-private")
	require.JSONEq(t, canceled, request(t, http.MethodPost, cancelPath, writer, "", http.StatusOK))
	legacyArgs := strings.Replace(jobArgs, "synthetic-observation", "legacy-observation", 1)
	require.Contains(t, mcpStructuredResult(t, legacy(writer, cancelTool, legacyArgs, http.StatusOK)), `"outcome":"canceled"`)
	var legacyCanceled, siblingPending bool
	require.NoError(t, db.QueryRow(t.Context(), `SELECT legacy.state='finished' AND legacy.canceled_at IS NOT NULL AND legacy.result->>'outcome'='canceled',
       sibling.state='pending' AND sibling.canceled_at IS NULL
FROM proof_observation_jobs legacy JOIN proof_observation_jobs sibling USING (organization_id)
WHERE legacy.organization_id=10 AND legacy.slug='legacy-observation' AND sibling.slug='sibling-observation'`).Scan(&legacyCanceled, &siblingPending))
	require.True(t, legacyCanceled)
	require.True(t, siblingPending)
	var revoked int
	require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM events WHERE organization_id=10
AND entity_slug='catalog-qa' AND action='revoke' AND actor_type='user' AND actor_slug='member'
AND event_class='security_audit' AND metadata->>'accepted'='true' AND slug LIKE 'evt-proof-observation-%'`).Scan(&revoked))
	require.Equal(t, 3, revoked)

	t.Run("policy writes need exact authority, consent and audit", func(t *testing.T) {
		const setTool = "set_proof_observation_policy"
		const settings = `{"enabled":false,"timeout_seconds":6,"evidence_ttl_seconds":180,"max_requests":10,"max_rows":120,"max_bytes":4096}`
		setArgs := strings.TrimSuffix(policyArgs, "}") + `,"body":` + settings + "}"
		request(t, http.MethodPut, policyPath, writer, settings, http.StatusForbidden)
		requireMCPErrorCode(t, call(writer, setTool, setArgs, http.StatusOK), "AUTH_FORBIDDEN")
		_, err := db.Exec(t.Context(), `
INSERT INTO permissions (resource,action) VALUES ('environments','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions (role_id,permission_id) SELECT 162,id FROM permissions WHERE (resource,action)=('environments','update');
`)
		require.NoError(t, err)
		for _, token := range []string{user, machine} {
			requireMCPErrorCode(t, call(token, setTool, setArgs, http.StatusOK), "AUTH_FORBIDDEN")
		}
		requireMCPErrorCode(t, call(writer, setTool, strings.Replace(setArgs, "catalog-qa", "catalog-staging", 1), http.StatusOK), "AUTH_FORBIDDEN")
		request(t, http.MethodPut, strings.Replace(policyPath, "/first/", "/second/", 1), writer, settings, http.StatusUnauthorized)

		audit.unavailable = true
		t.Cleanup(func() { audit.unavailable = false })
		requireMCPErrorCode(t, call(writer, setTool, setArgs, http.StatusOK), "PROOF_OBSERVATION_AUDIT_UNAVAILABLE")
		failure := request(t, http.MethodPut, policyPath, writer, settings, http.StatusServiceUnavailable)
		require.Contains(t, failure, "PROOF_OBSERVATION_AUDIT_UNAVAILABLE")
		audit.unavailable = false
		require.Contains(t, request(t, http.MethodGet, policyPath, writer, "", http.StatusOK), policy.Version)
		var stillPending bool
		require.NoError(t, db.QueryRow(t.Context(), `SELECT state='pending' AND canceled_at IS NULL
FROM proof_observation_jobs WHERE organization_id=10 AND slug='sibling-observation'`).Scan(&stillPending))
		require.True(t, stillPending)

		modernArgs := strings.Replace(setArgs, `"timeout_seconds":6`, `"timeout_seconds":6.0`, 1)
		modernResult := mcpStructuredResult(t, call(writer, setTool, modernArgs, http.StatusOK))
		require.Contains(t, modernResult, `"enabled":false`)
		require.NotContains(t, modernResult, policy.Version)
		require.JSONEq(t, modernResult, request(t, http.MethodGet, policyPath, writer, "", http.StatusOK))
		require.NoError(t, db.QueryRow(t.Context(), `SELECT state='finished' AND canceled_at IS NOT NULL AND result->>'outcome'='canceled'
FROM proof_observation_jobs WHERE organization_id=10 AND slug='sibling-observation'`).Scan(&stillPending))
		require.True(t, stillPending)

		legacyArgs := strings.Replace(setArgs, `"timeout_seconds":6`, `"timeout_seconds":7`, 1)
		legacyArgs = strings.Replace(legacyArgs, `"max_requests":10`, `"max_requests":1e1`, 1)
		legacyResult := mcpStructuredResult(t, legacy(writer, setTool, legacyArgs, http.StatusOK))
		require.Contains(t, legacyResult, `"timeout_seconds":7`)
		require.JSONEq(t, legacyResult, request(t, http.MethodGet, policyPath, writer, "", http.StatusOK))
		restResult := request(t, http.MethodPut, policyPath, writer, settings, http.StatusOK)
		require.Contains(t, restResult, `"timeout_seconds":6`)
		require.JSONEq(t, restResult, request(t, http.MethodGet, policyPath, writer, "", http.StatusOK))

		var accepted int
		require.NoError(t, db.QueryRow(t.Context(), `SELECT count(*) FROM events WHERE organization_id=10
AND entity_slug='catalog-qa' AND action='update' AND actor_type='user' AND actor_slug='member'
AND event_class='security_audit' AND metadata->>'accepted'='true' AND slug LIKE 'evt-proof-observation-%'`).Scan(&accepted))
		require.Equal(t, 4, accepted)
	})
}
