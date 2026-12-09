package e2e

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/executiondelivery"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
)

type staleBackendReviewDispatcher struct{}

func (staleBackendReviewDispatcher) Dispatch(ctx context.Context, tx postgres.DBTX, _ uuid.UUID) error {
	_, err := tx.Exec(ctx, "UPDATE projects SET updated_at=updated_at+interval '1 second' WHERE slug='reviewed-project'")
	return err
}

func TestReviewedBackendWorkerRejectsStaleProjectBeforeProviderContact(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	ctx := executiondelivery.WithInitiatingUser(t.Context(), "backend-reviewer")
	pool := e2edb.OpenIsolatedPostgresPool(t, "reviewed backend execution broker")
	_, err := pool.Exec(ctx, `
INSERT INTO organizations(slug,name) VALUES ('backend-review','Backend review');
INSERT INTO users(slug,email,role,verified_at) VALUES ('backend-reviewer','fixture@example.test','super_admin',now());
INSERT INTO projects(organization_id,slug,name) SELECT id,'reviewed-project','Project' FROM organizations;
INSERT INTO credentials(organization_id,slug,kind,credential_type,status,encrypted_payload)
SELECT id,'github-key','static_secret','git','active','\x01' FROM organizations;
INSERT INTO data_sources(organization_id,credential_id,slug,name,type,config,is_active)
SELECT organization_id,id,'github-source','GitHub source','github','{"repository":{"web_url":"https://github.com/acme/fixture"}}',true FROM credentials;`)
	require.NoError(t, err)
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	txm := postgres.NewTransactionManager(pool)
	admission := testutil.FakeOperationAdmission{}
	api, err := executionbroker.New(txm, cipher, staleBackendReviewDispatcher{}, 15*time.Second, nil, nil, admission)
	require.NoError(t, err)
	executor, err := executionbroker.New(txm, cipher, executionbroker.NewPollerDispatcher(), 15*time.Second, func(context.Context, model.DataSourceType, []byte, []byte) (connector.Connector, error) {
		return nil, errors.New("reviewed Git jobs should not construct a data connector")
	}, nil, admission)
	require.NoError(t, err)
	require.NoError(t, executor.Start(ctx, 1))
	t.Cleanup(func() { require.NoError(t, executor.Close()) })

	for _, snapshot := range []bool{false, true} {
		var projectUpdatedAt time.Time
		reviewed := pipelinegit.ReviewedBackendExecution{
			Org: "backend-review", Project: "reviewed-project", Source: "github-source", Credential: "github-key",
			ProjectUpdatedAt: &projectUpdatedAt,
		}
		require.NoError(t, pool.QueryRow(ctx, `
SELECT p.updated_at,s.updated_at,s.connection_test_revision,c.updated_at
FROM organizations o JOIN projects p ON p.organization_id=o.id
JOIN data_sources s ON s.organization_id=o.id JOIN credentials c ON c.id=s.credential_id WHERE o.slug=$1`, reviewed.Org).
			Scan(&projectUpdatedAt, &reviewed.SourceUpdatedAt, &reviewed.ConnectionRevision, &reviewed.CredentialUpdatedAt))
		auth := datasourcessvc.GitExecutionAuth{
			DataSourceType: model.DataSourceTypeGithub, GitWritable: true, GitDataSourceSlug: reviewed.Source.String(),
			GitCredentialSlug: reviewed.Credential.String(), GitCredentialRevision: reviewed.CredentialUpdatedAt.Format(time.RFC3339Nano),
			// A stale review must be rejected before attempting to decode or use this credential.
			CredentialsJSON: []byte("not-a-provider-credential"),
		}
		if snapshot {
			_, err = api.ExecuteGitSourceSnapshot(ctx, pipelinegit.RemoteSourceRequest{
				Reviewed: &reviewed, OrganizationSlug: reviewed.Org, DataSourceSlug: reviewed.Source,
				Auth: auth, Branch: "main", MaxBytes: 1024, MaxFiles: 10,
			})
		} else {
			_, err = api.ExecuteGitRepository(ctx, pipelinegit.RemoteRepositoryRequest{
				Reviewed: &reviewed, Auth: auth, Action: pipelinegit.RepositoryActionBootstrap,
				Operation: pipelinegit.RepositoryBootstrapOperation{OrganizationSlug: reviewed.Org, DataSourceSlug: reviewed.Source, Owner: "acme", Name: "fixture"},
			})
		}
		require.ErrorIs(t, err, pipelinegit.ErrReviewedBackendExecutionStale)
	}
	var rejected int
	require.NoError(t, pool.QueryRow(ctx, `
SELECT count(*) FROM execution_requests r JOIN execution_reviewed_backend_targets t ON t.request_id=r.id
WHERE r.kind IN ('reviewed_backend_template_bootstrap','reviewed_backend_template_snapshot') AND r.state='failed'`).Scan(&rejected))
	require.Equal(t, 2, rejected)
}
