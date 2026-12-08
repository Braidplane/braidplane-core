package e2e

import (
	"context"
	"crypto/sha256"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/proofcandidates"
	"github.com/Braidplane/braidplane-core/postgres/proofconfig"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/proofconfigsvc"
)

func TestStandingProofMappingStopsOnOriginOrPermissionLoss(t *testing.T) {
	if testing.Short() {
		t.Skip("requires PostgreSQL for retained Proof authority")
	}
	pool := e2edb.OpenPostgresPool(t, "standing Proof authority")
	txm := postgres.NewTransactionManager(pool)
	rollback := xerror.Unexpected().Detail("discard standing Proof fixture")
	err := txm.RunInTx(postgres.WithConsistentSnapshot(t.Context()), func(ctx context.Context, tx postgres.DBTX) error {
		const org, user slug.Slug = "proof-standing-fixture", "proof-standing-member"
		installation := seedStandingProofTarget(t, ctx, tx, org, "github")
		repo := proofcandidates.New()
		mappingID, err := repo.CreateMapping(ctx, tx, proofcandidates.CreateMappingParams{
			OrganizationSlug: org, ProjectSlug: "data", EnvironmentSlug: "staging", ProviderConnectionSlug: "github",
			Provider: "github", ProviderConnectionID: installation, RepositoryID: "42", TargetRef: "refs/heads/main", PipelinePath: "pipelines/acme.pipeline.yaml",
		})
		require.NoError(t, err)
		scope := authorization.DelegationScopeKey(authorization.SourceDelegatedUser, authorization.OperationEnableDataSourceProof)
		require.NotEmpty(t, scope)
		publicationScope := authorization.DelegationScopeKey(authorization.SourceDelegatedUser, authorization.OperationPublishStandingProofChecks)
		require.NotEmpty(t, publicationScope)
		require.NotEqual(t, scope, publicationScope)
		const issuer, audience = "https://core.example.test", "https://core.example.test/api/mcp"
		grantID, memberID, hash := seedStandingProofGrant(t, ctx, tx, org, user, issuer, audience, []string{scope, publicationScope})
		principal := authorization.DelegatedPrincipal{Organization: org, User: user, PrincipalID: fmt.Sprintf("member:%d", memberID)}
		admission := authorization.WithDelegatedPrincipal(ctx, principal, []string{scope}, func(context.Context, postgres.DBTX) error { return nil })
		admission = authorization.WithDelegatedCredential(admission, grantID, issuer, audience, hash)
		configuration, err := proofconfigsvc.New(txm, proofconfig.New(), repositories{}, eventtest.NewProducer(nil))
		require.NoError(t, err)
		settings := proofconfigsvc.Settings{Enabled: true, ExpectedRepositoryID: "42", Targets: []proofconfigsvc.Target{{
			Project: "data", Environment: "staging", Ref: "refs/heads/main", Path: "pipelines/acme.pipeline.yaml", CompareDeployed: true,
		}}}
		require.ErrorIs(t, configuration.EnableRetained(ctx, org, "github", principal.EventActor(), settings, proofconfigsvc.ActivationProviders{GitHub: true}), authorization.ErrQueuedDelegationDenied)
		require.NoError(t, configuration.EnableRetained(admission, org, "github", principal.EventActor(), settings, proofconfigsvc.ActivationProviders{GitHub: true}))
		legacyID := mappingID
		require.NoError(t, tx.QueryRow(ctx, `SELECT mapping.id FROM proof_change_candidate_mappings mapping
	JOIN organizations org ON org.id=mapping.organization_id WHERE org.slug=$1 AND mapping.disabled_at IS NULL`, org).Scan(&mappingID))
		require.NotEqual(t, legacyID, mappingID, "delegated activation must retire the native mapping")
		require.NoError(t, configuration.EnableRetained(admission, org, "github", principal.EventActor(), settings, proofconfigsvc.ActivationProviders{GitHub: true}))
		var matchingMappings int
		require.NoError(t, tx.QueryRow(ctx, `SELECT count(*) FROM proof_change_candidate_mappings mapping
	JOIN organizations org ON org.id=mapping.organization_id WHERE org.slug=$1`, org).Scan(&matchingMappings))
		require.Equal(t, 2, matchingMappings, "a retry by the same grant preserves the exact mapping")
		got, err := authorization.CheckStandingProofMapping(ctx, tx, org, mappingID)
		require.NoError(t, err)
		require.Equal(t, principal, got)
		_, err = tx.Exec(ctx, `UPDATE mcp_oauth_credentials SET expires_at=now()-interval '1 second' WHERE grant_id=$1`, grantID)
		require.NoError(t, err)
		got, err = authorization.CheckStandingProofMapping(ctx, tx, org, mappingID)
		require.NoError(t, err, "standing proof uses the origin grant after its access token expires")
		require.Equal(t, principal, got)

		_, err = authorization.CheckStandingProofPublication(ctx, tx, org, mappingID)
		require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost, "an assessment alone cannot publish")
		_, err = tx.Exec(ctx, `UPDATE mcp_oauth_credentials SET expires_at=now()+interval '10 minutes' WHERE grant_id=$1`, grantID)
		require.NoError(t, err)
		settings.PublishChecks = true
		require.ErrorIs(t, configuration.EnableRetained(admission, org, "github", principal.EventActor(), settings, proofconfigsvc.ActivationProviders{GitHub: true, PublishChecks: true}), authorization.ErrQueuedDelegationDenied)
		publisherCtx := authorization.WithDelegatedPrincipal(ctx, principal, []string{scope, publicationScope}, func(context.Context, postgres.DBTX) error { return nil })
		publisherCtx = authorization.WithDelegatedCredential(publisherCtx, grantID, issuer, audience, hash)
		require.ErrorIs(t, configuration.EnableRetained(publisherCtx, org, "github", principal.EventActor(), settings, proofconfigsvc.ActivationProviders{GitHub: true}), proofconfigsvc.ErrActivationUnavailable)
		require.NoError(t, configuration.EnableRetained(publisherCtx, org, "github", principal.EventActor(), settings, proofconfigsvc.ActivationProviders{GitHub: true, PublishChecks: true}))
		publisher, err := authorization.CheckStandingProofPublication(ctx, tx, org, mappingID)
		require.NoError(t, err)
		require.Equal(t, principal, publisher)
		_, err = tx.Exec(ctx, `UPDATE mcp_oauth_grants SET operation_scope_keys=array_remove(operation_scope_keys,$1) WHERE grant_id=$2`, publicationScope, grantID)
		require.NoError(t, err)
		_, err = authorization.CheckStandingProofPublication(ctx, tx, org, mappingID)
		require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
		_, err = authorization.CheckStandingProofMapping(ctx, tx, org, mappingID)
		require.NoError(t, err, "withdrawing publishing consent leaves assessments authorized")

		var legacyCount int
		require.NoError(t, tx.QueryRow(ctx, "SELECT count(*) FROM active_proof_candidate_mappings WHERE id=$1", mappingID).Scan(&legacyCount))
		require.Zero(t, legacyCount, "older workers must never see a delegated mapping")
		lookup := proofcandidates.WebhookMappingLookup{Provider: "github", ProviderConnectionID: installation, RepositoryID: "42", TargetRef: "refs/heads/main"}
		mappings, err := repo.ResolveWebhookMappings(ctx, tx, lookup)
		require.NoError(t, err)
		require.Len(t, mappings, 1)
		require.True(t, mappings[0].Delegated)
		_, err = repo.Create(ctx, tx, org, proofCandidate(mappingID, "unadmitted-proof-candidate"))
		require.ErrorIs(t, err, proofcandidates.ErrMappingTargetNotFound)
		_, err = repo.Create(proofcandidates.WithAdmittedMapping(ctx, org, mappingID, nil), tx, org, proofCandidate(mappingID, "admitted-proof-candidate"))
		require.NoError(t, err)

		_, err = tx.Exec(ctx, `DELETE FROM role_permissions rp USING organization_members m, permissions p
	WHERE m.id=$1 AND rp.role_id=m.role_id AND rp.permission_id=p.id AND p.resource='environments' AND p.action='read'`, memberID)
		require.NoError(t, err)
		_, err = authorization.CheckStandingProofMapping(ctx, tx, org, mappingID)
		require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
		_, err = tx.Exec(ctx, `DELETE FROM mcp_oauth_grants WHERE grant_id=$1`, grantID)
		require.NoError(t, err)
		_, err = authorization.CheckStandingProofMapping(ctx, tx, org, mappingID)
		require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
		require.NoError(t, tx.QueryRow(ctx, "SELECT count(*) FROM active_proof_candidate_mappings WHERE id=$1", mappingID).Scan(&legacyCount))
		require.Zero(t, legacyCount, "grant cleanup must not restore native access")
		return rollback
	})
	require.ErrorIs(t, err, rollback)
}

func seedStandingProofGrant(t *testing.T, ctx context.Context, tx postgres.DBTX, org, user slug.Slug, issuer, audience string, scopes []string) (int64, int32, string) {
	t.Helper()
	hash := fmt.Sprintf("%x", sha256.Sum256([]byte(user)))
	var grantID int64
	var memberID, roleID int32
	require.NoError(t, tx.QueryRow(ctx, `WITH member_user AS (
    INSERT INTO users (slug,email,role,verified_at) VALUES ($2::text,$2::text||'@example.test','user',now())
    RETURNING id,authentication_version
), member_role AS (
    INSERT INTO roles (organization_id,slug,name) SELECT id,'proof-author','Proof author' FROM organizations WHERE slug=$1
    RETURNING id,organization_id
), member AS (
    INSERT INTO organization_members (organization_id,user_id,role_id)
    SELECT member_role.organization_id, member_user.id, member_role.id FROM member_user, member_role RETURNING id
), tenant_grant AS (
    INSERT INTO mcp_oauth_grants (issuer,audience,client_id,member_id,authentication_version,operation_scope_keys,expires_at)
    SELECT $3,$4,'proof-client',member.id,member_user.authentication_version,$5::text[],now()+interval '1 hour'
    FROM member_user,member RETURNING grant_id, member_id
), token AS (
    INSERT INTO mcp_oauth_credentials (credential_hash,grant_id,kind,redirect_uri,challenge,expires_at)
    SELECT $6,grant_id,'access','','',now()+interval '10 minutes' FROM tenant_grant
) SELECT grant_id,member_id,(SELECT id FROM member_role) FROM tenant_grant`, org, user, issuer, audience, scopes, hash).Scan(&grantID, &memberID, &roleID))
	seedStandingProofPermissions(t, ctx, tx, roleID)
	return grantID, memberID, hash
}

func seedStandingProofPermissions(t *testing.T, ctx context.Context, tx postgres.DBTX, roleID int32) {
	t.Helper()
	_, err := tx.Exec(ctx, `INSERT INTO permissions(resource,action)
    VALUES ('datasources','read'), ('datasources','update'), ('pipelines','update'), ('pipelines','read'), ('projects','read'), ('environments','read')
    ON CONFLICT DO NOTHING`)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, `INSERT INTO role_permissions(role_id,permission_id)
SELECT $1::integer, permission.id FROM permissions permission
WHERE (permission.resource,permission.action) IN
    (('datasources','read'), ('datasources','update'), ('pipelines','update'), ('pipelines','read'), ('projects','read'), ('environments','read'))`, roleID)
	require.NoError(t, err)
}

func seedStandingProofTarget(t *testing.T, ctx context.Context, tx postgres.DBTX, org slug.Slug, provider string) string {
	t.Helper()
	_, err := tx.Exec(ctx, `WITH org AS (
    INSERT INTO organizations(slug,name) VALUES($1,$1) RETURNING id
), credential AS (
    INSERT INTO credentials(organization_id,slug,kind,status,encrypted_payload)
    SELECT id,$2::text,CASE $2::text WHEN 'gitlab' THEN 'oauth2_grant' ELSE 'static_secret' END,'active','fixture'::bytea
    FROM org RETURNING id,organization_id
), provider_oauth AS (
    INSERT INTO credential_oauth_grants(credential_id,provider,encrypted_token_set)
    SELECT id,'gitlab','fixture'::bytea FROM credential WHERE $2::text='gitlab'
), source AS (
    INSERT INTO data_sources(organization_id,credential_id,name,slug,type,config,is_active,proof_enabled)
    SELECT organization_id,id,$2::text,$2::text,$2::text,'{"repository":{"id":"42"}}',true,true FROM credential RETURNING id,organization_id
), project AS (
    INSERT INTO projects(organization_id,slug,name,pipeline_backend_data_source_id,pipeline_backend_repo,pipeline_backend_tracked_branch,pipeline_backend_pipeline_dir)
    SELECT organization_id,'data','Data',id,'https://'||$2::text||'.com/proof-test/data','main','pipelines' FROM source RETURNING id,organization_id
), environment AS (
    INSERT INTO environments(organization_id,slug,name) SELECT id,'staging','Staging' FROM org RETURNING id
)
INSERT INTO project_environments(organization_id,project_id,environment_id,is_default)
SELECT project.organization_id,project.id,environment.id,true FROM project,environment`, org, provider)
	require.NoError(t, err)
	if provider == "gitlab" {
		return "gitlab"
	}
	var installationID string
	require.NoError(t, tx.QueryRow(ctx, `WITH installation AS (
    INSERT INTO github_app_installations(organization_id,installation_id,account_id,account_login,account_type,repository_selection)
    SELECT id,id+1000000,id,'proof-test','Organization','selected' FROM organizations WHERE slug=$1
    RETURNING id,organization_id,installation_id
), repository AS (
    INSERT INTO github_app_repositories(organization_id,installation_id,repository_id,full_name,owner_login,name)
    SELECT organization_id,id,42,'proof-test/data','proof-test','data' FROM installation
) SELECT installation_id::text FROM installation`, org).Scan(&installationID))
	return installationID
}

func proofCandidate(mappingID int64, candidateSlug slug.Slug) proofcandidates.CreateCandidateParams {
	canonical := []byte(`{"metadata":{"slug":"acme"}}`)
	return proofcandidates.CreateCandidateParams{
		MappingID: mappingID, Slug: candidateSlug, CandidateKey: candidateSlug.String(), ChangeRequestID: "7",
		SourceRef: "refs/heads/feature", HeadSHA: "a123456789012345678901234567890123456789",
		SourceSHA256: fmt.Sprintf("sha256:%064d", 0), SpecHash: fmt.Sprintf("sha256:%x", sha256.Sum256(canonical)), CanonicalSpec: canonical,
	}
}
