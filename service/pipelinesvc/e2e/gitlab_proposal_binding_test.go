package e2e

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	pipelinesrepo "github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/postgres/projects"
)

func TestGitLabProjectProposalBindingRequiresExactScopedConnection(t *testing.T) {
	if testing.Short() {
		t.Skip("requires PostgreSQL")
	}
	ctx := t.Context()
	pool := openE2EPool(t)
	org := slug.Slug(fmt.Sprintf("gitlab-publication-%d", time.Now().UnixNano()))
	seedE2EOrg(t, pool, org)
	const source = "gitlab-publication-source"
	var sourceID, credentialID, grantID, connectionID int64
	require.NoError(t, pool.QueryRow(ctx, `WITH credential AS (
		INSERT INTO credentials (organization_id,slug,kind,status)
		SELECT id,'publication-credential','oauth2_grant','active' FROM organizations WHERE slug=$1
		RETURNING id,organization_id
	), grant_row AS (
		INSERT INTO credential_oauth_grants (credential_id,provider,encrypted_token_set,scopes,account,access_token_expires_at)
		SELECT id,'gitlab','fixture',ARRAY['read_user','write_repository'],'{"ID":"72","Email":"fixture@example.test"}',clock_timestamp()-interval '1 minute'
		FROM credential RETURNING id
	), connection AS (
		INSERT INTO organization_gitlab_connections (organization_id,credential_id) SELECT organization_id,id FROM credential RETURNING *
	), data_source AS (
		INSERT INTO data_sources (organization_id,credential_id,organization_gitlab_connection_id,name,slug,type,is_active,config)
		SELECT organization_id,credential_id,id,'Synthetic project source',$2,'gitlab',true,
			'{"repository":{"id":"42","full_name":"synthetic-core308/nested/pipelines","web_url":"https://gitlab.com/synthetic-core308/nested/pipelines"}}'
		FROM connection RETURNING id
	) SELECT data_source.id,credential.id,grant_row.id,connection.id FROM data_source,credential,grant_row,connection`, org, source).
		Scan(&sourceID, &credentialID, &grantID, &connectionID))
	projectRepo := projects.NewRepository()
	binding := projects.BindProposalAuthorityParams{OrgSlug: org, ProjectSlug: defaultProjectSlug, DataSourceSlug: source}
	backend := &projects.SetPipelineBackendParams{
		OrgSlug: org, Slug: defaultProjectSlug, PipelineBackendDataSourceSlug: source,
		PipelineBackendRepo: "gitlab.com/synthetic-core308/nested/pipelines", PipelineBackendTrackedBranch: "main", PipelineBackendPipelineDir: "pipelines",
	}
	txm := postgres.NewTransactionManager(pool)
	attach := func() {
		t.Helper()
		require.NoError(t, txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
			if err := projectRepo.SetPipelineBackend(ctx, tx, backend); err != nil {
				return err
			}
			if err := projectRepo.RevokeChangedProposalAuthority(ctx, tx, binding); err != nil {
				return err
			}
			return projectRepo.BindGitLabProposalAuthority(ctx, tx, binding)
		}))
	}
	exec := func(statement string, args ...any) {
		t.Helper()
		_, err := pool.Exec(ctx, statement, args...)
		require.NoError(t, err)
	}
	boundCount := func() int {
		t.Helper()
		var count int
		require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM pipeline_proposal_authorities WHERE data_source_id=$1 AND revoked_at IS NULL`, sourceID).Scan(&count))
		return count
	}
	attach()
	require.Zero(t, boundCount(), "Git-over-HTTP write scope alone cannot bind merge request publication")
	exec(`UPDATE credential_oauth_grants SET scopes=ARRAY['read_user','api'] WHERE id=$1`, grantID)
	attach()
	require.Zero(t, boundCount(), "API scope alone cannot bind the branch push")
	exec(`UPDATE credential_oauth_grants SET scopes=ARRAY['read_user','api','write_repository'] WHERE id=$1`, grantID)
	exec(`INSERT INTO pipeline_proposal_authorities (organization_id,project_id,data_source_id,credential_id,publication_mode,
		provider_host,provider_account_id,provider_repository_id,provider_credential_id,executing_principal_id,executing_principal_display,authority_source)
		SELECT organization_id,id,$1,$2,'organization_service','gitlab.com','72','42',$3,'72','Legacy GitLab','gitlab_oauth'
		FROM projects WHERE pipeline_backend_data_source_id=$1`, sourceID, credentialID, fmt.Sprint(grantID))
	attach()
	require.Equal(t, 1, boundCount())
	var rowID, boundCredential int64
	var mode, host, account, repository, grant, display, authoritySource string
	require.NoError(t, pool.QueryRow(ctx, `SELECT id,credential_id,publication_mode,provider_host,provider_account_id,provider_repository_id,
		provider_credential_id,executing_principal_display,authority_source
		FROM pipeline_proposal_authorities WHERE data_source_id=$1 AND revoked_at IS NULL`, sourceID).
		Scan(&rowID, &boundCredential, &mode, &host, &account, &repository, &grant, &display, &authoritySource))
	require.Equal(t, credentialID, boundCredential)
	require.Equal(t, []string{"organization_service", "gitlab.com", "72", "42", fmt.Sprint(grantID), "Configured GitLab connection", "gitlab_oauth_connection"},
		[]string{mode, host, account, repository, grant, display, authoritySource})
	var legacyRevoked bool
	require.NoError(t, pool.QueryRow(ctx, `SELECT revoked_at IS NOT NULL FROM pipeline_proposal_authorities
		WHERE data_source_id=$1 AND authority_source='gitlab_oauth'`, sourceID).Scan(&legacyRevoked))
	require.True(t, legacyRevoked, "saving an eligible connection replaces the previous native binding")
	visible, err := pipelinesrepo.New().FindProposalAuthority(ctx, pool, org, defaultProjectSlug)
	require.NoError(t, err, "an expired access token must remain eligible for guarded renewal")
	require.Equal(t, rowID, visible.ID)
	require.Equal(t, "refs/heads/main", visible.GitBaseRef)
	require.NotEmpty(t, visible.GitCredentialRevision)
	exec(`UPDATE credentials SET updated_at=updated_at+interval '1 second' WHERE id=$1`, credentialID)
	attach()
	var sameID int64
	require.NoError(t, pool.QueryRow(ctx, `SELECT id FROM pipeline_proposal_authorities WHERE data_source_id=$1 AND revoked_at IS NULL`, sourceID).Scan(&sameID))
	require.Equal(t, rowID, sameID, "renewal of the same OAuth connection preserves the project identity")

	exec(`UPDATE data_sources SET config=jsonb_set(config,'{repository,web_url}','"https://gitlab.com/other/pipelines"') WHERE id=$1`, sourceID)
	attach()
	require.Zero(t, boundCount(), "changing only the saved destination cannot keep the authority")
	exec(`UPDATE data_sources SET config='{"repository":{"id":"43","full_name":"synthetic-core308/next","web_url":"https://gitlab.example.test/installed/synthetic-core308/next"}}' WHERE id=$1`, sourceID)
	backend.PipelineBackendRepo = "https://gitlab.example.test/installed/synthetic-core308/next"
	attach()
	var newID int64
	require.NoError(t, pool.QueryRow(ctx, `SELECT id,provider_repository_id,provider_host FROM pipeline_proposal_authorities WHERE data_source_id=$1 AND revoked_at IS NULL`, sourceID).
		Scan(&newID, &repository, &host))
	require.NotEqual(t, rowID, newID)
	require.Equal(t, "43", repository)
	require.Equal(t, "gitlab.example.test", host)
	var otherCredential int64
	require.NoError(t, pool.QueryRow(ctx, `INSERT INTO credentials (organization_id,slug,kind,status)
		SELECT organization_id,'replacement-credential','oauth2_grant','active' FROM organization_gitlab_connections WHERE id=$1 RETURNING id`, connectionID).Scan(&otherCredential))
	exec(`UPDATE organization_gitlab_connections SET credential_id=$2 WHERE id=$1`, connectionID, otherCredential)
	attach()
	require.Zero(t, boundCount(), "a rotated connection must not keep an old attached credential authorized")
}
