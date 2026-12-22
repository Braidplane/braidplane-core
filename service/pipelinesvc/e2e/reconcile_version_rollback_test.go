package e2e

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/pipelinefixture"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/odcscontracts"
	repo "github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
)

type interruptedVersionWrite struct {
	repo.Repository
	stage string
}

func (r interruptedVersionWrite) CreateVersion(ctx context.Context, tx postgres.DBTX, org, project slug.Slug, params repo.CreateVersionParams) (*repo.PipelineVersion, error) {
	v, err := r.Repository.CreateVersion(ctx, tx, org, project, params)
	if err == nil && r.stage == "insert" {
		return nil, context.Canceled
	}
	return v, err
}

func (r interruptedVersionWrite) SetCurrentVersion(ctx context.Context, tx postgres.DBTX, org, project, pipeline slug.Slug, id int64) error {
	if err := r.Repository.SetCurrentVersion(ctx, tx, org, project, pipeline, id); err != nil {
		return err
	}
	if r.stage == "pointer" {
		return context.Canceled
	}
	return nil
}

func testReconcileRetainsActiveVersion(t *testing.T) {
	ctx := t.Context()
	pool := openIntegrationPool(t)
	txm := postgres.NewTransactionManager(pool)
	org, project, id := slug.Slug("reconcile-rollback"), defaultProjectSlug, slug.Slug("orders")
	seedPipelineDeploymentOrg(t, pool, org)
	seedPipelineDeploymentEnvironment(t, pool, org, project, "dev")
	store := newIntegrationPipelineStore(t)
	svc := newPipelineDeploymentIntegrationService(t, pool, txm, store)
	spec := pipelineDeploymentIntegrationPipeline(id, "Original orders")
	materializePipelines(t, ctx, store, org, project, spec)
	before, err := store.FindSpec(ctx, org, project, id)
	require.NoError(t, err)
	actor := model.UserEventActor("editor")
	active, err := svc.Deploy(ctx, org, project, "dev", id, actor, pipelinesvc.DeployPipelineRequest{SpecHash: *before.CurrentVersionSpecHash})
	require.NoError(t, err)
	assertRetained := func(t *testing.T) {
		t.Helper()
		current, err := store.FindSpec(ctx, org, project, id)
		require.NoError(t, err)
		require.Equal(t, before, current)
		versions, err := store.ListVersions(ctx, org, project, id, model.ListRequest{})
		require.NoError(t, err)
		require.Len(t, versions, 1)
		require.Equal(t, *before.CurrentVersionID, versions[0].ID)
		deployment, err := store.FindDeployment(ctx, org, project, "dev", id)
		require.NoError(t, err)
		require.Equal(t, active.Revision, deployment.Revision)
		require.Equal(t, active.CurrentVersionID, deployment.CurrentVersionID)
		require.Nil(t, deployment.CurrentResolutionDigest)
	}
	spec.Metadata.Name = "Replacement orders"
	for _, stage := range []string{"insert", "pointer"} {
		t.Run(stage, func(t *testing.T) {
			interrupted, err := pipelinesvc.NewPipelineStore(pool, txm, interruptedVersionWrite{repo.New(), stage}, odcscontracts.NewRepository())
			require.NoError(t, err)
			require.ErrorIs(t, pipelinefixture.Materialize(ctx, interrupted, org, project, spec), context.Canceled)
			assertRetained(t)
		})
	}
	missing := strings.Repeat("a", 64)
	for _, req := range []pipelinesvc.DeployPipelineRequest{{CompiledPlanDigest: &missing}, {ResolutionDigest: &missing}} {
		req.SpecHash = active.CurrentVersionSpecHash
		req.ExpectedRevision = &active.Revision
		_, err := svc.Deploy(ctx, org, project, "dev", id, actor, req)
		require.ErrorIs(t, err, deploymentplan.ErrInvalid)
		assertRetained(t)
	}
	materializePipelines(t, ctx, store, org, project, spec)
	after, err := store.FindSpec(ctx, org, project, id)
	require.NoError(t, err)
	require.NotEqual(t, *before.CurrentVersionID, *after.CurrentVersionID)
	require.Equal(t, spec.Metadata.Name, after.Name)
}
