package e2e

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/odcscontracts"
	pipelinesrepo "github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/postgres/pipelinetriggers"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/pipelinetriggersvc"
)

func TestPipelineCatalogPagination(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}

	ctx := t.Context()
	pool := openIntegrationPool(t)
	txm := postgres.NewTransactionManager(pool)
	store, err := pipelinesvc.NewPipelineStore(pool, txm, pipelinesrepo.New(), odcscontracts.NewRepository())
	require.NoError(t, err)
	svc := newPipelineDeploymentIntegrationService(t, pool, txm, store)

	org := slug.Slug(fmt.Sprintf("pagination-%d", time.Now().UnixNano()))
	otherOrg := slug.Slug(org.String() + "-other")
	project := defaultProjectSlug
	seedPipelineDeploymentOrg(t, pool, org)
	seedPipelineDeploymentOrg(t, pool, otherOrg)
	seedPipelineDeploymentEnvironment(t, pool, org, project, "dev")
	seedPipelineDeploymentEnvironment(t, pool, org, project, "prod")
	seedPipelineDeploymentEnvironment(t, pool, otherOrg, project, "dev")

	var hashes []string
	for _, name := range []string{"First", "Second", "Third"} {
		materializePipelines(t, ctx, store, org, project, pipelineDeploymentIntegrationPipeline("alpha", name))
		spec, err := store.FindSpec(ctx, org, project, "alpha")
		require.NoError(t, err)
		require.NotNil(t, spec.CurrentVersionSpecHash)
		hashes = append(hashes, *spec.CurrentVersionSpecHash)
	}
	materializePipelines(t, ctx, store, org, project,
		pipelineDeploymentIntegrationPipeline("alpha", "Third"),
		pipelineDeploymentIntegrationPipeline("bravo", "Bravo"),
		pipelineDeploymentIntegrationPipeline("charlie", "Charlie"),
	)
	materializePipelines(t, ctx, store, otherOrg, project, pipelineDeploymentIntegrationPipeline("alpha", "Other organization"))
	for _, pipeline := range []slug.Slug{"charlie", "alpha", "bravo"} {
		spec, err := store.FindSpec(ctx, org, project, pipeline)
		require.NoError(t, err)
		require.NotNil(t, spec.CurrentVersionSpecHash)
		_, err = svc.Deploy(ctx, org, project, "dev", pipeline, model.SystemEventActor(),
			pipelinesvc.DeployPipelineRequest{SpecHash: *spec.CurrentVersionSpecHash})
		require.NoError(t, err)
	}

	// Set ties explicitly so the test exercises the second ORDER BY column.
	_, err = pool.Exec(ctx, `
		UPDATE pipeline_versions pv SET created_at = '2026-01-01T00:00:00Z'
		FROM projects p JOIN organizations o ON p.organization_id = o.id
		WHERE pv.project_id = p.id AND o.slug = $1 AND p.slug = $2 AND pv.pipeline_slug = 'alpha'`, org, project)
	require.NoError(t, err)
	_, err = pool.Exec(ctx, `
		UPDATE pipeline_deployments pd SET updated_at = '2026-01-01T00:00:00Z'
		FROM projects p JOIN organizations o ON p.organization_id = o.id
		WHERE pd.project_id = p.id AND o.slug = $1 AND p.slug = $2`, org, project)
	require.NoError(t, err)

	_, err = pool.Exec(ctx, `
		INSERT INTO pipeline_triggers (project_id, project_environment_id, pipeline_id, pipeline_slug, slug, name,
		    trigger_type, enabled, version_policy, schedule_cron, schedule_timezone, schedule_misfire_policy,
		    created_by_actor_type, updated_by_actor_type, created_at)
		SELECT p.id, pe.id, ps.id, ps.slug, fixture.slug, fixture.slug,
		    'schedule', fixture.enabled, 'latest_deployed', '0 2 * * *', 'UTC', 'skip',
		    'system', 'system', '2026-01-01T00:00:00Z'::timestamptz
		FROM (VALUES ('alpha', 'on-one', true), ('alpha', 'on-two', true), ('alpha', 'on-three', true),
		             ('alpha', 'off-one', false), ('bravo', 'other-trigger', true)) fixture(pipeline, slug, enabled)
		JOIN pipeline_specs ps ON ps.slug = fixture.pipeline
		JOIN projects p ON p.id = ps.project_id
		JOIN organizations o ON o.id = p.organization_id
		JOIN project_environments pe ON pe.project_id = p.id
		JOIN environments e ON e.id = pe.environment_id
		WHERE o.slug = $1 AND p.slug = $2 AND e.slug = 'dev'`, org, project)
	require.NoError(t, err)

	triggerService := pipelinetriggersvc.New(false, txm, pipelinetriggers.NewRepository(), nil, nil, nil)
	triggerCursor := assertPipelineCatalogPages(t, []string{"on-two", "on-three", "on-one"},
		func(req *model.ListRequest) (model.ListResponse[model.PipelineTrigger], error) {
			filters := model.PipelineTriggerListRequest{PipelineSlug: "alpha", Enabled: new(true)}
			if req != nil {
				filters.ListRequest = *req
			}
			return triggerService.ListPipelineTriggers(ctx, org, project, "dev", filters)
		}, func(v model.PipelineTrigger) string { return v.Slug.String() })
	_, err = triggerService.ListPipelineTriggers(ctx, org, project, "dev", model.PipelineTriggerListRequest{
		PipelineSlug: "alpha", Enabled: new(false), ListRequest: model.ListRequest{Cursor: triggerCursor},
	})
	require.ErrorIs(t, err, xerror.InvalidInput(xerror.Cursor))

	versionCursor := assertPipelineCatalogPages(t, []string{hashes[2], hashes[1], hashes[0]},
		func(req *model.ListRequest) (model.ListResponse[*pipelinesvc.PipelineVersionSummary], error) {
			return svc.ListVersions(ctx, org, project, "alpha", req)
		}, func(v *pipelinesvc.PipelineVersionSummary) string { return v.SpecHash })
	deploymentCursor := assertPipelineCatalogPages(t, []string{"alpha", "bravo", "charlie"},
		func(req *model.ListRequest) (model.ListResponse[*pipelinesvc.PipelineDeploymentDetail], error) {
			return svc.ListDeployments(ctx, org, project, "dev", req)
		}, func(v *pipelinesvc.PipelineDeploymentDetail) string { return v.PipelineSlug.String() })

	_, err = svc.ListVersions(ctx, otherOrg, project, "alpha", &model.ListRequest{Cursor: versionCursor})
	require.ErrorIs(t, err, xerror.InvalidInput(xerror.Cursor))
	_, err = svc.ListVersions(ctx, org, project, "alpha", &model.ListRequest{Cursor: deploymentCursor})
	require.ErrorIs(t, err, xerror.InvalidInput(xerror.Cursor))
	_, err = svc.ListDeployments(ctx, org, project, "prod", &model.ListRequest{Cursor: deploymentCursor})
	require.ErrorIs(t, err, xerror.InvalidInput(xerror.Cursor))
	_, err = svc.ListDeployments(ctx, otherOrg, project, "dev", &model.ListRequest{Cursor: deploymentCursor})
	require.ErrorIs(t, err, xerror.InvalidInput(xerror.Cursor))
	empty, err := svc.ListDeployments(ctx, org, project, "prod", &model.ListRequest{Direction: model.ListDirectionPrev})
	require.NoError(t, err)
	require.Empty(t, empty.Items)
	require.False(t, empty.HasMore)
	require.Nil(t, empty.PrevCursor)
	require.Nil(t, empty.NextCursor)
}

func assertPipelineCatalogPages[T any](t *testing.T, want []string, list func(*model.ListRequest) (model.ListResponse[T], error), key func(T) string) string {
	t.Helper()

	unpaged, err := list(nil)
	require.NoError(t, err)
	require.Len(t, unpaged.Items, len(want))
	for i, item := range unpaged.Items {
		require.Equal(t, want[i], key(item))
	}
	first, err := list(&model.ListRequest{Limit: 1})
	require.NoError(t, err)
	require.Len(t, first.Items, 1)
	require.Equal(t, want[0], key(first.Items[0]))
	require.True(t, first.HasMore)
	require.Nil(t, first.PrevCursor)
	require.NotNil(t, first.NextCursor)

	middle, err := list(&model.ListRequest{Limit: 1, Cursor: *first.NextCursor})
	require.NoError(t, err)
	require.Len(t, middle.Items, 1)
	require.Equal(t, want[1], key(middle.Items[0]))
	require.True(t, middle.HasMore)
	require.NotNil(t, middle.PrevCursor)
	require.NotNil(t, middle.NextCursor)
	last, err := list(&model.ListRequest{Limit: 1, Cursor: *middle.NextCursor})
	require.NoError(t, err)
	require.Len(t, last.Items, 1)
	require.Equal(t, want[2], key(last.Items[0]))
	require.False(t, last.HasMore)
	require.Nil(t, last.NextCursor)
	require.NotNil(t, last.PrevCursor)

	fromEnd, err := list(&model.ListRequest{Limit: 1, Direction: model.ListDirectionPrev})
	require.NoError(t, err)
	require.Equal(t, last, fromEnd)
	back, err := list(&model.ListRequest{Limit: 1, Direction: model.ListDirectionPrev, Cursor: *last.PrevCursor})
	require.NoError(t, err)
	require.Equal(t, middle, back)
	back, err = list(&model.ListRequest{Limit: 1, Direction: model.ListDirectionPrev, Cursor: *middle.PrevCursor})
	require.NoError(t, err)
	require.Equal(t, first, back)

	_, err = list(&model.ListRequest{Cursor: "invalid-token!"})
	require.ErrorIs(t, err, xerror.InvalidInput(xerror.Cursor))
	return *first.NextCursor
}
