package e2e

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	"github.com/Braidplane/braidplane-core/pkg/oauthflow"
	"github.com/Braidplane/braidplane-core/pkg/queue"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/proofcandidates"
	"github.com/Braidplane/braidplane-core/postgres/proofreceipts"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/githubappsvc"
	"github.com/Braidplane/braidplane-core/service/proofcandidatesvc"
	"github.com/Braidplane/braidplane-core/service/proofwebhooksvc"
	workerproducer "github.com/Braidplane/braidplane-core/service/worker/producer"
)

func checkDelegatedProofActivation(t *testing.T, db *pgxpool.Pool, policy authorization.Service, github *githubappsvc.Service, enqueuer queue.Enqueuer, user, machine, native string,
	request func(*testing.T, string, string, string, string, int) string, setAvailable, setChecksAvailable func(bool), calls ...mcpFixtureCall,
) {
	t.Helper()
	ctx := t.Context()
	exec := func(statement string) {
		t.Helper()
		_, err := db.Exec(ctx, statement)
		require.NoError(t, err)
	}
	exec(`WITH installation AS (
    INSERT INTO github_app_installations(organization_id,installation_id,account_id,account_login,account_type,repository_selection)
    VALUES (10,9571,9572,'proof-fixture','Organization','selected') RETURNING id
)
INSERT INTO github_app_repositories(organization_id,installation_id,repository_id,full_name,owner_login,name)
SELECT 10,id,9573,'proof-fixture/etl','proof-fixture','etl' FROM installation;
INSERT INTO credentials(id,organization_id,slug,kind,status,encrypted_payload)
VALUES (9571,10,'proof-activation','static_secret','active','synthetic'::bytea);
INSERT INTO data_sources(id,organization_id,credential_id,slug,name,type,config,is_active)
VALUES (9571,10,9571,'proof-activation','Proof fixture','github','{"repository":{"id":"9573"}}',true);
INSERT INTO projects(id,organization_id,slug,name,pipeline_backend_data_source_id,pipeline_backend_repo,pipeline_backend_tracked_branch,pipeline_backend_pipeline_dir)
VALUES (9571,10,'proof-activation','Proof fixture',9571,'https://github.com/proof-fixture/etl','main','pipelines');
INSERT INTO project_environments(id,organization_id,project_id,environment_id) VALUES (9571,10,9571,71);
INSERT INTO roles(id,organization_id,name,slug) VALUES
    (9571,10,'Proof source','proof-activation-source'), (9572,10,'Proof pipelines','proof-activation-pipelines'),
    (9573,10,'Proof project','proof-activation-project'), (9574,10,'Proof environment','proof-activation-environment');
INSERT INTO permissions(resource,action) VALUES
    ('environments','read'), ('datasources','read'), ('datasources','update'),('pipelines','read'),('pipelines','update') ON CONFLICT DO NOTHING;
INSERT INTO role_permissions(role_id,permission_id)
SELECT CASE resource WHEN 'datasources' THEN 9571 WHEN 'pipelines' THEN 9572 WHEN 'projects' THEN 9573 ELSE 9574 END,id
FROM permissions WHERE (resource,action) IN (('datasources','read'),('datasources','update'),('pipelines','read'),('pipelines','update'),('projects','read'),('environments','read'));
INSERT INTO authorization_scoped_grants(organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id) VALUES
    (10,19,NULL,9571,'resource','datasources',9571), (10,NULL,15,9571,'resource','datasources',9571),
    (10,19,NULL,9572,'organization','organizations',10), (10,NULL,15,9572,'organization','organizations',10),
    (10,19,NULL,9573,'resource','projects',9571), (10,NULL,15,9573,'resource','projects',9571);`)
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(ctx), `DELETE FROM proof_change_candidates WHERE mapping_id IN (SELECT id FROM proof_change_candidate_mappings WHERE data_source_id=9571);
DELETE FROM proof_change_candidate_mappings WHERE data_source_id=9571;
DELETE FROM authorization_scoped_grants WHERE role_id BETWEEN 9571 AND 9574;
DELETE FROM role_permissions WHERE role_id BETWEEN 9571 AND 9574;
DELETE FROM roles WHERE id BETWEEN 9571 AND 9574;
DELETE FROM project_environments WHERE id=9571;
DELETE FROM projects WHERE id=9571;
DELETE FROM data_sources WHERE id=9571;
DELETE FROM credentials WHERE id=9571;
DELETE FROM github_app_repositories WHERE organization_id=10 AND repository_id=9573;
DELETE FROM github_app_installations WHERE organization_id=10 AND installation_id=9571;`)
		require.NoError(t, err)
	})
	const path = "/organizations/first/data-sources/proof-activation/proof/activation"
	const tool = "enable_data_source_proof"
	const body = `{"expected_repository_id":"9573","targets":[{"project_slug":"proof-activation","environment_slug":"catalog-qa","target_ref":"refs/heads/main","pipeline_path":"pipelines/runs.yaml"}]}`
	const args = `{"path":{"ds_slug":"proof-activation"},"body":` + body + `}`
	const response = `{"data_source_slug":"proof-activation","enabled":true,"publish_checks":false}`
	request(t, http.MethodPost, path, native, body, http.StatusForbidden)
	request(t, http.MethodPost, path, user, body, http.StatusForbidden)
	for _, call := range calls {
		requireMCPErrorCode(t, call(user, tool, args, http.StatusOK), "AUTH_FORBIDDEN")
	}
	exec(`INSERT INTO authorization_scoped_grants(organization_id,member_id,api_key_id,role_id,scope,target_kind,target_id) VALUES
    (10,19,NULL,9574,'resource','project_environments',9571), (10,NULL,15,9574,'resource','project_environments',9571);`)
	require.JSONEq(t, response, request(t, http.MethodPost, path, user, body, http.StatusOK))
	for _, call := range calls {
		require.JSONEq(t, response, mcpStructuredResult(t, call(user, tool, args, http.StatusOK)))
	}
	var ownedUser bool
	var count int
	var userMappingID, grantID int64
	require.NoError(t, db.QueryRow(ctx, `SELECT count(*),bool_and(origin.user_grant_id=credential.grant_id), min(mapping.id), min(origin.user_grant_id)
FROM proof_change_candidate_mappings mapping JOIN proof_change_mapping_delegations origin ON origin.mapping_id=mapping.id
CROSS JOIN mcp_oauth_credentials credential WHERE mapping.data_source_id=9571 AND credential.credential_hash=$1`,
		oauthflow.HashState(user)).Scan(&count, &ownedUser, &userMappingID, &grantID))
	require.Equal(t, 1, count)
	require.True(t, ownedUser)
	requireProofOriginMutationBlocked(t, db, userMappingID, `UPDATE mcp_oauth_grants SET revoked_at=now() WHERE grant_id=$1`, grantID)

	publishBody := strings.Replace(body, `"targets":`, `"publish_checks":true,"targets":`, 1)
	publishArgs := `{"path":{"ds_slug":"proof-activation"},"body":` + publishBody + `}`
	publishResponse := `{"data_source_slug":"proof-activation","enabled":true,"publish_checks":true}`
	require.Contains(t, request(t, http.MethodPost, path, user, publishBody, http.StatusServiceUnavailable), "PROOF_ACTIVATION_UNAVAILABLE")
	setChecksAvailable(true)
	t.Cleanup(func() { setChecksAvailable(false) })
	publishScope := authorization.DelegationScopeKey(authorization.SourceDelegatedUser, authorization.OperationPublishStandingProofChecks)
	var originalScopes []string
	require.NoError(t, db.QueryRow(ctx, `SELECT operation_scope_keys FROM mcp_oauth_grants WHERE grant_id=$1`, grantID).Scan(&originalScopes))
	t.Cleanup(func() {
		_, err := db.Exec(context.WithoutCancel(ctx), `UPDATE mcp_oauth_grants SET operation_scope_keys=$1 WHERE grant_id=$2`, originalScopes, grantID)
		require.NoError(t, err)
	})
	_, err := db.Exec(ctx, `UPDATE mcp_oauth_grants SET operation_scope_keys=array_remove(operation_scope_keys,$1) WHERE grant_id=$2`, publishScope, grantID)
	require.NoError(t, err)
	request(t, http.MethodPost, path, user, publishBody, http.StatusForbidden)
	for _, call := range calls {
		requireMCPErrorCode(t, call(user, tool, publishArgs, http.StatusOK), "AUTH_FORBIDDEN")
	}
	_, err = db.Exec(ctx, `UPDATE mcp_oauth_grants SET operation_scope_keys=array_append(operation_scope_keys,$1) WHERE grant_id=$2`, publishScope, grantID)
	require.NoError(t, err)
	require.JSONEq(t, publishResponse, request(t, http.MethodPost, path, user, publishBody, http.StatusOK))
	for _, call := range calls {
		require.JSONEq(t, publishResponse, mcpStructuredResult(t, call(user, tool, publishArgs, http.StatusOK)))
	}

	require.JSONEq(t, response, mcpStructuredResult(t, calls[1](machine, tool, args, http.StatusOK)))
	var owner, client string
	var mappingID int64
	require.NoError(t, db.QueryRow(ctx, `SELECT mapping.id,origin.principal_id,origin.machine_client_id
FROM proof_change_candidate_mappings mapping JOIN proof_change_mapping_delegations origin ON origin.mapping_id=mapping.id
WHERE mapping.data_source_id=9571 AND mapping.disabled_at IS NULL`).Scan(&mappingID, &owner, &client))
	require.Equal(t, "api_key:15", owner)
	require.NotEmpty(t, client)
	requireProofOriginMutationBlocked(t, db, mappingID, `UPDATE mcp_oauth_machine_clients SET revoked_at=now() WHERE client_id=$1`, client)
	requireProofOriginMutationBlocked(t, db, mappingID, `DELETE FROM authorization_scoped_grants WHERE role_id=$1 AND api_key_id=15`, 9574)
	requireProofOriginMutationBlocked(t, db, mappingID, `UPDATE project_environments SET deleted_at=now() WHERE id=$1`, 9571)
	fixture := &proofActivationWebhookFixture{t: t, mappingID: mappingID}
	txm := postgres.NewTransactionManager(db)
	repo := proofcandidates.New()
	audit := &projectAudit{}
	candidates, err := proofcandidatesvc.New(txm, repo, fixture, audit)
	require.NoError(t, err)
	producer, err := workerproducer.NewProofWebhookProducer(enqueuer)
	require.NoError(t, err)
	webhooks, err := proofwebhooksvc.New(txm, repo, proofcandidates.NewDeliveryClaimer(), candidates, fixture, producer, github, fixture, true, policy)
	require.NoError(t, err)
	event := gitprovider.VerifiedChangeEvent{
		DeliveryID: "proof-activation-fixture", BodySHA256: "15093e6be2726d567f5d01b37b86eeb6377d5cd209657311ff369855a16d0c28",
		Provider: repostore.ProviderGitHub, ProviderConnectionID: "9571", RepositoryID: "9573",
		ChangeRequestID: "1", TargetRef: "refs/heads/main", SourceRef: "refs/heads/topic",
		HeadSHA: "0123456789abcdef0123456789abcdef01234567", Action: gitprovider.ChangeActionUpsert,
	}
	require.NoError(t, webhooks.Process(ctx, event))
	require.Equal(t, []model.EventActor{model.APIKeyEventActor("worker")}, audit.actors)
	require.Equal(t, 1, fixture.reads)
	require.Equal(t, 1, fixture.compiles)
	exec(`DELETE FROM authorization_scoped_grants WHERE role_id=9574 AND api_key_id=15`)
	require.ErrorIs(t, webhooks.Process(ctx, event), proofwebhooksvc.ErrDeliveryRejected)
	require.Equal(t, 1, fixture.reads)
	require.Equal(t, 1, fixture.compiles)

	exec(`INSERT INTO authorization_scoped_grants(organization_id,api_key_id,role_id,scope,target_kind,target_id)
VALUES (10,15,9574,'resource','project_environments',9571)`)
	const settingsRoute = "/organizations/first/data-sources/proof-activation/proof"
	const sourceArgs = `{"path":{"ds_slug":"proof-activation"}}`
	const disabled = `{"data_source_slug":"proof-activation","enabled":false,"publish_checks":false}`
	const disableBody = `{"enabled":false,"publish_checks":true,"expected_repository_id":"9573","targets":[{"project_slug":"proof-activation","environment_slug":"catalog-qa","target_ref":"refs/heads/main","pipeline_path":"pipelines/ignored-while-disabled.yaml"}]}`
	const retainedDisabled = `"publish_checks":false`
	currentPath := "pipelines/runs.yaml"
	for _, principal := range []struct {
		token string
		call  mcpFixtureCall
		path  string
		actor string
	}{{user, calls[0], "pipelines/modern.yaml", "member:19"}, {machine, calls[1], "pipelines/legacy.yaml", "api_key:15"}} {
		disabledState := mcpStructuredResult(t, principal.call(principal.token, "disable_data_source_proof", sourceArgs, http.StatusOK))
		require.JSONEq(t, disabled, disabledState)
		retained := mcpStructuredResult(t, principal.call(principal.token, "get_data_source_proof_configuration", sourceArgs, http.StatusOK))
		require.Contains(t, retained, currentPath)
		require.Contains(t, retained, retainedDisabled)
		update := strings.Replace(publishArgs, "pipelines/runs.yaml", principal.path, 1)
		require.JSONEq(t, publishResponse, mcpStructuredResult(t, principal.call(principal.token, tool, update, http.StatusOK)))
		require.NoError(t, db.QueryRow(ctx, `SELECT origin.principal_id
FROM proof_change_candidate_mappings mapping JOIN proof_change_mapping_delegations origin ON origin.mapping_id=mapping.id
WHERE mapping.data_source_id=9571 AND mapping.disabled_at IS NULL`).Scan(&owner))
		require.Equal(t, principal.actor, owner)
		currentPath = principal.path
		saved := request(t, http.MethodGet, settingsRoute, user, "", http.StatusOK)
		require.Contains(t, saved, currentPath)
		require.Contains(t, saved, `"publish_checks":true`)
	}
	retained := request(t, http.MethodPut, settingsRoute, user, disableBody, http.StatusOK)
	require.Contains(t, retained, currentPath)
	require.Contains(t, retained, retainedDisabled)
	require.NotContains(t, retained, "pipelines/modern.yaml")
	require.NotContains(t, retained, "pipelines/ignored-while-disabled.yaml")

	setAvailable(false)
	t.Cleanup(func() { setAvailable(true) })
	require.Contains(t, request(t, http.MethodPost, path, user, body, http.StatusServiceUnavailable), "PROOF_ACTIVATION_UNAVAILABLE")
	for _, call := range calls {
		requireMCPErrorCode(t, call(user, tool, args, http.StatusOK), "MCP_CAPABILITY_UNAVAILABLE")
	}
}

func requireProofOriginMutationBlocked(t *testing.T, db *pgxpool.Pool, mappingID int64, statement string, arg any) {
	t.Helper()
	ctx := t.Context()
	txm := postgres.NewTransactionManager(db)
	require.NoError(t, txm.RunInTx(postgres.WithConsistentSnapshot(ctx), func(ctx context.Context, tx postgres.DBTX) error {
		require.NoError(t, authorization.LockStandingProofMapping(ctx, tx, "first", "proof-activation", mappingID))
		concurrent, err := db.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = concurrent.Rollback(ctx) }()
		_, err = concurrent.Exec(ctx, "SET LOCAL lock_timeout='100ms'")
		require.NoError(t, err)
		_, err = concurrent.Exec(ctx, statement, arg)
		var pgErr *pgconn.PgError
		require.ErrorAs(t, err, &pgErr)
		require.Equal(t, "55P03", pgErr.Code)
		return nil
	}))
}

type proofActivationWebhookFixture struct {
	t               *testing.T
	mappingID       int64
	reads, compiles int
}

func (f *proofActivationWebhookFixture) VerifySource(ctx context.Context, mapping proofcandidates.Mapping, _ gitprovider.VerifiedChange) ([]byte, error) {
	require.True(f.t, providercall.HasCheck(ctx))
	require.NoError(f.t, providercall.CheckDispatch(ctx))
	require.Equal(f.t, f.mappingID, mapping.ID)
	f.reads++
	return []byte(`metadata:
  slug: proof-activation-fixture
  name: Proof activation fixture
steps:
  - kind: query
    slug: fetch-orders
    query:
      data_source_ref: local-orders
      operation_type: sql
      operation_ref: read-orders
      output_contract:
        representation: rows
        fields:
          - name: id
            type: string
            required: true
`), nil
}

func (f *proofActivationWebhookFixture) Compile(ctx context.Context, org, _ slug.Slug) (*proofreceipts.Receipt, error) {
	require.Equal(f.t, f.mappingID, proofcandidates.AdmittedMappingID(ctx, org))
	require.Equal(f.t, authorization.SourceDelegatedMachine, authorization.DelegatedSource(ctx))
	require.NoError(f.t, authorization.CheckPipelineInputRead(ctx, org, authorization.Input{
		Resource: model.ResourceEnvironments,
		Target:   model.AuthorizationTarget{Kind: "project_environments", ProjectSlug: "proof-activation", EnvironmentSlug: "catalog-qa"},
	}))
	f.compiles++
	return &proofreceipts.Receipt{}, nil
}

func (f *proofActivationWebhookFixture) Publish(context.Context, model.ProofReceipt) error {
	f.t.Fatal("delegated assessment triggered native publication")
	return nil
}
