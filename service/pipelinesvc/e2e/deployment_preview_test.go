package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/clock"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/fakes"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/compiledplans"
	"github.com/Braidplane/braidplane-core/postgres/datasourcerefs"
	"github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/postgres/deploymentresolutions"
	"github.com/Braidplane/braidplane-core/postgres/driftimpact"
	"github.com/Braidplane/braidplane-core/postgres/environments"
	"github.com/Braidplane/braidplane-core/postgres/incrementalcheckpoints"
	"github.com/Braidplane/braidplane-core/postgres/odcscontracts"
	"github.com/Braidplane/braidplane-core/postgres/pipelineruns"
	"github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/postgres/queries"
	"github.com/Braidplane/braidplane-core/service/datasourcerefssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/environmentssvc"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

type previewQueryExecutor struct {
	noopQueryExecutor
	txm postgres.TransactionManager
}

func (e previewQueryExecutor) FindBySlug(ctx context.Context, org, source, operation slug.Slug) (*queriessvc.Query, error) {
	return postgres.InRead(ctx, e.txm, func(ctx context.Context, db postgres.DBTX) (*queriessvc.Query, error) {
		saved, _, err := queries.New().FindBySlug(ctx, db, org, source, operation)
		if err != nil {
			return nil, err
		}
		return &queriessvc.Query{Slug: saved.Slug, Data: saved.Data, UpdatedAt: saved.UpdatedAt}, nil
	})
}

type deploymentPreviewFixture struct {
	pool         *pgxpool.Pool
	txm          postgres.TransactionManager
	store        pipelinesvc.PipelineStore
	refs         datasourcerefssvc.Service
	svc          pipelinesvc.Service
	admission    *fakes.AdmissionService
	environments environmentssvc.Service
}

func newDeploymentPreviewFixture(t *testing.T, org, project slug.Slug) deploymentPreviewFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	pool := openIntegrationPool(t)
	txm := postgres.NewTransactionManager(pool)
	seedPipelineDeploymentOrg(t, pool, org)
	seedPipelineDeploymentEnvironment(t, pool, org, project, "dev")
	seedPipelineDeploymentEnvironment(t, pool, org, project, "prod")
	t.Cleanup(func() {
		_, err := pool.Exec(context.Background(), `DELETE FROM data_source_bindings WHERE organization_id=(SELECT id FROM organizations WHERE slug=$1)`, org)
		require.NoError(t, err)
	})
	_, err := pool.Exec(ctx, `WITH credential AS (
		INSERT INTO credentials(organization_id, slug, kind, credential_type, status, encrypted_payload)
		SELECT id, 'synthetic-credential', 'static_secret', 'postgres', 'active', ''::bytea
		FROM organizations WHERE slug=$1 RETURNING id, organization_id
	) INSERT INTO data_sources(organization_id, credential_id, slug, name, type, config, is_active, read_only)
	SELECT organization_id, id, target, target, 'postgres',
	       '{"host":"redacted-host.test","port":5432,"database":"synthetic"}', true, target = 'read-only'
	FROM credential CROSS JOIN unnest(ARRAY['shared-input','dev-warehouse','prod-warehouse','replacement','read-only']) target`, org)
	require.NoError(t, err)
	sources := &fakes.DataSourceService{FindBySlugFn: func(ctx context.Context, org, source slug.Slug) (*datasourcessvc.DataSource, error) {
		return postgres.InRead(ctx, txm, func(ctx context.Context, db postgres.DBTX) (*datasourcessvc.DataSource, error) {
			stored, err := datasources.New().FindBySlug(ctx, db, org, source)
			if err != nil {
				return nil, err
			}
			return &datasourcessvc.DataSource{
				Slug: stored.Slug, Type: stored.Type, Config: stored.Config, IsActive: stored.IsActive,
				ReadOnly:  stored.ReadOnly,
				CreatedAt: stored.CreatedAt, ConnectionRevision: stored.ConnectionTestRevision,
			}, nil
		})
	}}
	store, err := pipelinesvc.NewPipelineStore(pool, txm, pipelines.New(), odcscontracts.NewRepository())
	require.NoError(t, err)
	events := eventtest.NewProducer(nil)
	refs := datasourcerefssvc.New(txm, datasourcerefs.NewRepository(), sources, events)
	environmentService := environmentssvc.New(txm, environments.NewRepository(), events)
	admission := &fakes.AdmissionService{}
	clock := clock.New()
	svc, err := pipelinesvc.New(compiledplans.NewRepository(), deploymentresolutions.NewRepository(),
		store, pool, txm, pipelineruns.New(), incrementalcheckpoints.New(),
		pipelineruntime.NewRunStore(txm, pool, clock, testutil.FakeRunSucceededNotifier{}, pipelineruns.New()),
		driftimpact.New(), previewQueryExecutor{txm: txm}, allowAuthorizationService{},
		admission, sources, &fakes.ProjectsService{}, &ownershipGitSourceResolver{}, clock,
		noopPipelineRunProducer{}, noopPipelineGitProducer{}, events, resolutionRuntimeResolver{refs},
		testSinkEffectLedger(t, txm), newTestProofLinks(), testutil.FakeRunSucceededNotifier{})
	require.NoError(t, err)
	return deploymentPreviewFixture{pool: pool, txm: txm, store: store, refs: refs, svc: svc, admission: admission, environments: environmentService}
}

func TestDeploymentPreviewGuardsResolvedTargets(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	org, project, name := slug.Slug("preview-synthetic"), defaultProjectSlug, slug.Slug("sync")
	fixture := newDeploymentPreviewFixture(t, org, project)
	pool, txm, store, refs, svc := fixture.pool, fixture.txm, fixture.store, fixture.refs, fixture.svc
	admission, environmentService := fixture.admission, fixture.environments
	actor := model.SystemEventActor()
	pipeline := pipelineDeploymentIntegrationPipeline(name, "Synthetic preview")
	pipeline.Steps[0].Query.OutputContract = pipelineFixtureContract()
	pipeline.Steps[0].Query.Parameters = map[string]any{"region": "{{runtime.env.region}}"}
	pipeline.Steps[0].Query.OperationRef = ""
	pipeline.Steps[0].Query.OperationInline = map[string]any{"sql": "SELECT 'private-fixture-input'"}
	pipeline.Steps = append(pipeline.Steps, pipelinespec.Step{
		Kind: "sink", Slug: "store", Sink: &pipelinespec.SinkSpec{
			Input: &pipelinespec.StepInput{FromStep: pipeline.Steps[0].Slug}, DataSourceSlug: "destination",
			InputContract: pipelineFixtureContract(), OperationType: "sql", OperationRef: "save-orders", IdempotencyClass: pipelinespec.SinkIdempotencyClassNaturallyIdempotent,
		},
	})
	materializePipelines(t, ctx, store, org, project, pipeline)
	spec, err := store.FindSpec(ctx, org, project, name)
	require.NoError(t, err)
	hash := *spec.CurrentVersionSpecHash
	_, err = environmentService.UpsertRuntimeVariableDefinition(ctx, org, model.RuntimeVariableDefinition{
		Key: "region", ValueType: model.RuntimeVariableValueTypeText, DefaultValue: new("private-fixture-default"),
	}, nil, actor)
	require.NoError(t, err)
	allow := func(context.Context, slug.Slug, slug.Slug, bool) error { return nil }
	req := pipelinesvc.DeployPipelineRequest{SpecHash: hash, PreviewAccess: allow}
	_, err = svc.PreviewDeployment(ctx, org, project, "dev", name, req)
	require.Error(t, err)
	require.Contains(t, xerror.PublicDetail(err), "Set up reference acme-postgres before reviewing again. Create it for this pipeline if needed")
	_, err = refs.SyncPipelineDataSourceRefs(ctx, org, project, pipeline, actor)
	require.NoError(t, err)
	for _, source := range []slug.Slug{"dev-warehouse", "prod-warehouse", "replacement"} {
		_, _, err = queries.New().Create(ctx, pool, org, source, &queries.CreateParams{
			Slug: "save-orders", Name: "Save orders", Data: json.RawMessage(`{"statement":"private-fixture-write"}`),
		})
		require.NoError(t, err)
	}
	for env, target := range map[slug.Slug]slug.Slug{"dev": "dev-warehouse", "prod": "prod-warehouse"} {
		_, err = refs.UpsertEnvironmentBinding(ctx, org, project, name, env, "acme-postgres", model.UpsertDataSourceBinding{DataSourceSlug: "shared-input"}, actor)
		require.NoError(t, err)
		_, err = refs.UpsertEnvironmentBinding(ctx, org, project, name, env, "destination", model.UpsertDataSourceBinding{DataSourceSlug: target}, actor)
		require.NoError(t, err)
	}

	app := resolutionAPI(svc, nil, nil, refs)
	path := func(env string) string {
		return fmt.Sprintf("/organizations/%s/projects/%s/environments/%s/pipelines/%s/deployment:preview", org, project, env, name)
	}
	var dev, prod api.PipelineDeploymentPreview
	resolutionPost(t, app, path("dev"), api.PipelineDeploymentPreviewRequest{SpecHash: hash}, http.StatusOK, &dev)
	responseBody := resolutionPost(t, app, path("prod"), api.PipelineDeploymentPreviewRequest{SpecHash: hash}, http.StatusOK, &prod)
	require.Equal(t, dev.CandidateSpecHash, prod.CandidateSpecHash)
	require.NotEqual(t, dev.PreviewDigest, prod.PreviewDigest)
	require.Equal(t, "dev-warehouse", dev.CandidateTargets[1].DataSourceSlug)
	require.Equal(t, "prod-warehouse", prod.CandidateTargets[1].DataSourceSlug)
	require.Equal(t, "save-orders", *prod.CandidateTargets[1].OperationSlug)
	require.EqualValues(t, 0, prod.DeploymentRevision)
	raw, err := json.Marshal(prod)
	require.NoError(t, err)
	for _, sensitive := range []string{"private-fixture-input", "private-fixture-write", "private-fixture-default", "synthetic-credential", "redacted-host.test"} {
		require.NotContains(t, string(raw), sensitive)
		require.NotContains(t, string(responseBody), sensitive)
	}
	_, err = svc.GetDeployment(ctx, org, project, "prod", name)
	require.ErrorIs(t, err, pipelinesvc.ErrPipelineDeploymentNotFound)

	// A source denied inside confirmation must leave the deployment untouched.
	deny := func(_ context.Context, source, _ slug.Slug, _ bool) error {
		if source == "prod-warehouse" {
			return pipelinesvc.ErrDeploymentPreviewDenied
		}
		return nil
	}
	unauthorized := req
	unauthorized.PreviewAccess = deny
	_, err = svc.PreviewDeployment(ctx, org, project, "prod", name, unauthorized)
	require.ErrorIs(t, err, pipelinesvc.ErrDeploymentPreviewDenied)
	unauthorized.PreviewDigest, unauthorized.ExpectedRevision = &prod.PreviewDigest, &prod.DeploymentRevision
	_, err = svc.Deploy(ctx, org, project, "prod", name, actor, unauthorized)
	require.ErrorIs(t, err, pipelinesvc.ErrDeploymentPreviewDenied)

	// Pause after the transaction resolves the binding, then commit a rebind
	// before confirmation can lock it. The old snapshot cannot deploy.
	resolved, rebindFinished := make(chan struct{}), make(chan struct{})
	afterRebind := make(chan error, 1)
	reviewed := req
	reviewed.PreviewDigest, reviewed.ExpectedRevision = &prod.PreviewDigest, &prod.DeploymentRevision
	reviewed.PreviewAccess = func(ctx context.Context, source, operation slug.Slug, _ bool) error {
		if source == "prod-warehouse" && operation == "" {
			close(resolved)
			select {
			case <-rebindFinished:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	go func() {
		_, deployErr := svc.Deploy(ctx, org, project, "prod", name, actor, reviewed)
		afterRebind <- deployErr
	}()
	select {
	case <-resolved:
	case err := <-afterRebind:
		t.Fatalf("confirmation exited before resolving target: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	_, err = refs.UpsertEnvironmentBinding(ctx, org, project, name, "prod", "destination", model.UpsertDataSourceBinding{DataSourceSlug: "replacement"}, actor)
	close(rebindFinished)
	require.NoError(t, err)
	require.ErrorIs(t, <-afterRebind, pipelinesvc.ErrDeploymentPreviewStale)
	_, err = svc.GetDeployment(ctx, org, project, "prod", name)
	require.ErrorIs(t, err, pipelinesvc.ErrPipelineDeploymentNotFound)

	fresh, err := svc.PreviewDeployment(ctx, org, project, "prod", name, req)
	require.NoError(t, err)
	require.Equal(t, slug.Slug("replacement"), fresh.Targets[1].DataSource)
	reviewed.PreviewAccess = allow
	reviewed.PreviewDigest, reviewed.ExpectedRevision = &fresh.Digest, &fresh.DeploymentRevision
	_, err = pool.Exec(ctx, `UPDATE queries q SET updated_at=clock_timestamp()
		FROM data_sources ds, organizations o
		WHERE q.data_source_id=ds.id AND ds.organization_id=o.id
		  AND o.slug=$1 AND ds.slug='replacement' AND q.slug='save-orders'`, org)
	require.NoError(t, err)
	_, err = svc.Deploy(ctx, org, project, "prod", name, actor, reviewed)
	require.ErrorIs(t, err, pipelinesvc.ErrDeploymentPreviewStale)
	fresh, err = svc.PreviewDeployment(ctx, org, project, "prod", name, req)
	require.NoError(t, err)
	reviewed.PreviewDigest, reviewed.ExpectedRevision = &fresh.Digest, &fresh.DeploymentRevision
	deployed, err := svc.Deploy(ctx, org, project, "prod", name, actor, reviewed)
	require.NoError(t, err)
	require.EqualValues(t, 1, deployed.Revision)

	current, err := svc.PreviewDeployment(ctx, org, project, "prod", name, req)
	require.NoError(t, err)
	require.Equal(t, "live", current.CurrentTargetsStatus)
	require.Equal(t, deployed.Revision, current.DeploymentRevision)
	require.Empty(t, current.Changes)
	_, err = svc.Deploy(ctx, org, project, "prod", name, actor, reviewed)
	require.ErrorIs(t, err, pipelinesvc.ErrDeploymentPreviewStale)

	// An override that did not exist in the confirmation snapshot must also
	// invalidate the review, even though no variable row could be locked there.
	snapshotRead, overrideWritten := make(chan struct{}), make(chan struct{})
	admission.CheckPipelineDeploymentAdmissionFn = func(ctx context.Context, _, _, _ slug.Slug) error {
		if err := txm.RunRead(ctx, func(ctx context.Context, db postgres.DBTX) error {
			return db.QueryRow(ctx, "SELECT 1 FROM organizations WHERE slug=$1", org).Scan(new(int))
		}); err != nil {
			return err
		}
		close(snapshotRead)
		select {
		case <-overrideWritten:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	reviewed.PreviewDigest, reviewed.ExpectedRevision = &current.Digest, &current.DeploymentRevision
	go func() {
		_, deployErr := svc.Deploy(ctx, org, project, "prod", name, actor, reviewed)
		afterRebind <- deployErr
	}()
	select {
	case <-snapshotRead:
	case err := <-afterRebind:
		t.Fatalf("confirmation exited before reading its snapshot: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	_, err = environmentService.UpsertRuntimeVariable(ctx, org, "prod", model.UpsertRuntimeVariable{
		Key: "region", ValueType: model.RuntimeVariableValueTypeText, Value: "private-fixture-override",
	}, actor)
	close(overrideWritten)
	require.NoError(t, err)
	require.ErrorIs(t, <-afterRebind, pipelinesvc.ErrDeploymentPreviewStale)
	admission.CheckPipelineDeploymentAdmissionFn = nil

	// An older write version can use a ref whose current contract only declares reads.
	// Preview projects the safe expansion and confirmation persists it only after review.
	const candidateRef = "candidate-destination"
	pipeline.Steps[1].Sink.DataSourceSlug = candidateRef
	materializePipelines(t, ctx, store, org, project, pipeline)
	spec, err = store.FindSpec(ctx, org, project, name)
	require.NoError(t, err)
	newHash := *spec.CurrentVersionSpecHash
	require.NotEqual(t, hash, newHash)
	read := model.DataSourceRefCapabilityPipelineSource
	write := model.DataSourceRefCapabilityPipelineSink
	_, err = refs.CreateDataSourceRef(ctx, org, project, name, model.NewDataSourceRef{
		Slug: candidateRef, Name: "Candidate destination", DataSourceType: model.DataSourceTypePostgres,
		RequiredCapabilities: []model.DataSourceRefCapability{read},
	}, actor)
	require.NoError(t, err)
	_, err = refs.UpsertEnvironmentBinding(ctx, org, project, name, "prod", candidateRef, model.UpsertDataSourceBinding{DataSourceSlug: "prod-warehouse"}, actor)
	require.NoError(t, err)
	req.SpecHash = newHash
	fresh, err = svc.PreviewDeployment(ctx, org, project, "prod", name, req)
	require.NoError(t, err)
	require.Len(t, fresh.Changes, 1)
	require.Equal(t, slug.Slug("replacement"), fresh.Changes[0].Before.DataSource)
	require.Equal(t, slug.Slug("prod-warehouse"), fresh.Changes[0].After.DataSource)
	ref, err := refs.GetDataSourceRef(ctx, org, project, name, candidateRef)
	require.NoError(t, err)
	require.Equal(t, []model.DataSourceRefCapability{read}, ref.RequiredCapabilities)

	// The prior version's ref does not occur in the candidate but matters to the comparison.
	_, err = refs.UpsertEnvironmentBinding(ctx, org, project, name, "prod", "destination", model.UpsertDataSourceBinding{DataSourceSlug: "dev-warehouse"}, actor)
	require.NoError(t, err)
	reviewed.SpecHash = newHash
	reviewed.PreviewDigest, reviewed.ExpectedRevision = &fresh.Digest, &fresh.DeploymentRevision
	_, err = svc.Deploy(ctx, org, project, "prod", name, actor, reviewed)
	require.ErrorIs(t, err, pipelinesvc.ErrDeploymentPreviewStale)
	ref, err = refs.GetDataSourceRef(ctx, org, project, name, candidateRef)
	require.NoError(t, err)
	require.Equal(t, []model.DataSourceRefCapability{read}, ref.RequiredCapabilities)

	fresh, err = svc.PreviewDeployment(ctx, org, project, "prod", name, req)
	require.NoError(t, err)
	require.Equal(t, slug.Slug("dev-warehouse"), fresh.Changes[0].Before.DataSource)
	reviewed.PreviewDigest, reviewed.ExpectedRevision = &fresh.Digest, &fresh.DeploymentRevision
	// An operation deleted from the old version's source invalidates the displayed comparison.
	require.NoError(t, queries.New().Delete(ctx, pool, org, "dev-warehouse", "save-orders"))
	_, err = svc.Deploy(ctx, org, project, "prod", name, actor, reviewed)
	require.ErrorIs(t, err, pipelinesvc.ErrDeploymentPreviewStale)

	fresh, err = svc.PreviewDeployment(ctx, org, project, "prod", name, req)
	require.NoError(t, err)
	require.Equal(t, "unavailable", fresh.CurrentTargetsStatus)
	reviewed.PreviewDigest, reviewed.ExpectedRevision = &fresh.Digest, &fresh.DeploymentRevision
	_, err = svc.Deploy(ctx, org, project, "prod", name, actor, reviewed)
	require.NoError(t, err)
	ref, err = refs.GetDataSourceRef(ctx, org, project, name, candidateRef)
	require.NoError(t, err)
	require.ElementsMatch(t, []model.DataSourceRefCapability{read, write}, ref.RequiredCapabilities)
}
