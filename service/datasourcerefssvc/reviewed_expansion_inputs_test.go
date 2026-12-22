package datasourcerefssvc

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/eventssvc"
	"github.com/Braidplane/braidplane-core/service/protectedenv"
)

type expansionPolicy struct {
	authorization.Service
	denyKind   string
	denyUpdate bool
}

func (p expansionPolicy) Can(_ context.Context, in authorization.Input) (bool, error) {
	return in.Target.Kind != p.denyKind && (!p.denyUpdate || in.Action != model.Update), nil
}

func expansionContext(ctx context.Context, policy expansionPolicy, operation string) context.Context {
	ctx = authorization.WithDelegatedPrincipal(ctx, authorization.DelegatedPrincipal{Organization: "acme", User: "alice"}, nil, func(context.Context, postgres.DBTX) error { return nil })
	return authorization.WithPipelineInputAuthorization(ctx, policy, operation)
}

type refAuditLog []eventssvc.CreateEventParams

func (log *refAuditLog) CreateEvent(_ context.Context, params eventssvc.CreateEventParams) (*model.Event, error) {
	*log = append(*log, params)
	return &model.Event{Slug: params.Slug}, nil
}

func expansionFixture() (*fakeDataSourceRefsRepository, *pipelinespec.Pipeline) {
	repo := newFakeDataSourceRefsRepository(testServiceConfig{
		dataSourceRefs: map[string]*model.DataSourceRef{"users": newTestDataSourceRef("users", model.DataSourceTypeHTTP, model.DataSourceRefCapabilityPipelineSource)},
		bindings: map[string]*model.DataSourceBinding{"dev/users": {
			EnvironmentSlug: "dev", DataSourceRefSlug: "users", DataSourceSlug: "users-api", DataSourceType: model.DataSourceTypeHTTP, DataSourceActive: true,
			RequiredCapabilities: []model.DataSourceRefCapability{model.DataSourceRefCapabilityPipelineSource},
		}},
	})
	spec := newPipelineWithLogicalRef("users")
	spec.Steps[0].Query.OperationType = "http"
	spec.Steps = append(spec.Steps, pipelinespec.Step{Kind: "sink", Slug: "save-users", Sink: &pipelinespec.SinkSpec{
		DataSourceSlug: "users", OperationType: "http", OperationRef: "save",
		Input:            &pipelinespec.StepInput{FromStep: "fetch-users"},
		IdempotencyClass: pipelinespec.SinkIdempotencyClassIdempotentWithKey,
	}})
	return repo, spec
}

func TestReviewedExpansionTracksBindingAndTransaction(t *testing.T) {
	t.Parallel()
	repo, spec := expansionFixture()
	var log refAuditLog
	newSession := func() Service {
		return New(testutil.FakeTransactionManager{Tx: &struct{ postgres.DBTX }{}}, repo, &fakeDataSourcesService{}, eventtest.NewProducer(&log))
	}
	svc := newSession()
	ctx := expansionContext(t.Context(), expansionPolicy{}, "deployPipeline")
	preview := func(confirm bool) *ResolvedPipeline {
		t.Helper()
		result, err := svc.PreviewPipelineDataSourceRefs(ctx, "acme", "ops", "dev", spec, spec, confirm, nil)
		require.NoError(t, err)
		require.True(t, result.RefSyncRequired)
		require.Len(t, result.ReviewedRefExpansions, 1)
		require.Len(t, result.Resolutions, 2)
		return result
	}
	before := preview(false)
	require.Equal(t, slug.Slug("users-api"), before.Pipeline.Steps[1].Sink.DataSourceSlug)
	binding := repo.bindings[bindingKey("dev", "users")]
	binding.DataSourceSlug = "replacement"
	after := preview(true)
	update := after.ReviewedRefExpansions[0]
	require.NotEqual(t, before.ReviewedRefExpansions[0].Digest, update.Digest)
	require.Equal(t, update.Digest, preview(false).ReviewedRefExpansions[0].Digest)
	require.Equal(t, 1, update.AffectedBindings)
	require.Equal(t, slug.Slug("replacement"), after.Pipeline.Steps[0].Query.DataSourceSlug)
	require.Equal(t, slug.Slug("replacement"), after.Pipeline.Steps[1].Sink.DataSourceSlug)
	require.Equal(t, slug.Slug("users"), spec.Steps[1].Sink.DataSourceSlug)
	actor := model.UserEventActor("alice")
	for _, review := range [][]ReviewedRefExpansion{before.ReviewedRefExpansions, after.ReviewedRefExpansions} {
		result, err := newSession().ApplyReviewedRefExpansions(ctx, "acme", "ops", defaultTestPipelineSlug, review, actor)
		require.ErrorIs(t, err, errReviewedRefExpansionForbidden)
		require.Nil(t, result)
	}
	require.Empty(t, log)
	ref := repo.refs[refKey(defaultTestPipelineSlug, "users")]
	require.Equal(t, []model.DataSourceRefCapability{model.DataSourceRefCapabilityPipelineSource}, ref.RequiredCapabilities)
	result, err := svc.ApplyReviewedRefExpansions(ctx, "acme", "ops", defaultTestPipelineSlug, after.ReviewedRefExpansions, actor)
	require.NoError(t, err)
	require.Len(t, result.Items, 1)
	require.Equal(t, PipelineDataSourceRefSyncStatusUpdated, result.Items[0].Status)
	require.ElementsMatch(t, []model.DataSourceRefCapability{model.DataSourceRefCapabilityPipelineSource, model.DataSourceRefCapabilityPipelineSink}, ref.RequiredCapabilities)
	require.Len(t, log, 1)
	require.Equal(t, model.EventActionUpdate, log[0].Action)
	require.Equal(t, "users", log[0].Metadata["data_source_ref_slug"])
	require.ElementsMatch(t, []string{"pipeline_source", "pipeline_sink"}, log[0].Metadata["required_capabilities"])
}

func TestReviewedExpansionRejectsChangedInputs(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		change func(*fakeDataSourceRefsRepository)
		want   error
	}{
		{"unavailable protection", func(r *fakeDataSourceRefsRepository) {
			r.protectedBindingEnvs = []model.ProjectEnvironmentProtection{{EnvironmentSlug: "prod", Protected: true}}
		}, ErrReviewedRefExpansionBindingUnavailable},
		{"confirmation required", func(r *fakeDataSourceRefsRepository) {
			r.protectedBindingEnvs = []model.ProjectEnvironmentProtection{{EnvironmentSlug: "dev", Protected: true}}
		}, protectedenv.ErrConfirmationRequired},
		{"changed type", func(r *fakeDataSourceRefsRepository) {
			r.refs[refKey(defaultTestPipelineSlug, "users")].DataSourceType = model.DataSourceTypePostgres
		}, ErrDataSourceRefIncompatible},
		{"read only", func(r *fakeDataSourceRefsRepository) {
			r.bindings[bindingKey("dev", "users")].DataSourceReadOnly = true
		}, datasourcessvc.ErrDataSourceReadOnly},
		{"invalid timestamp", func(r *fakeDataSourceRefsRepository) {
			ref := r.refs[refKey(defaultTestPipelineSlug, "users")]
			ref.UpdatedAt = ref.UpdatedAt.AddDate(10000, 0, 0)
		}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo, spec := expansionFixture()
			tc.change(repo)
			var log refAuditLog
			svc := New(testutil.FakeTransactionManager{}, repo, &fakeDataSourcesService{}, eventtest.NewProducer(&log))
			ctx := expansionContext(t.Context(), expansionPolicy{}, "deployPipeline")
			out, err := svc.PreviewPipelineDataSourceRefs(ctx, "acme", "ops", "dev", spec, spec, true, nil)
			if tc.want != nil {
				require.ErrorIs(t, err, tc.want)
			} else {
				require.ErrorContains(t, err, "year")
			}
			require.Nil(t, out)
			require.Empty(t, log)
		})
	}
}

func TestReviewedExpansionRequiresInputPermissions(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"data_source_refs", "project_environments", "data_source_bindings", "datasources"} {
		t.Run(kind, func(t *testing.T) {
			repo, spec := expansionFixture()
			svc := New(testutil.FakeTransactionManager{}, repo, &fakeDataSourcesService{}, eventtest.NewProducer(nil))
			ctx := expansionContext(t.Context(), expansionPolicy{denyKind: kind}, "deployPipeline")
			out, err := svc.PreviewPipelineDataSourceRefs(ctx, "acme", "ops", "dev", spec, spec, true, nil)
			require.Nil(t, out)
			var xe *xerror.Error
			require.ErrorAs(t, err, &xe)
			require.Equal(t, "PIPELINE_INPUT_FORBIDDEN", xe.Code())
			require.ErrorContains(t, err, "Permission to read a pipeline input")
		})
	}
	repo, spec := expansionFixture()
	svc := New(testutil.FakeTransactionManager{}, repo, &fakeDataSourcesService{}, eventtest.NewProducer(nil))
	ctx := expansionContext(t.Context(), expansionPolicy{denyUpdate: true}, "deployPipeline")
	_, err := svc.PreviewPipelineDataSourceRefs(ctx, "acme", "ops", "dev", spec, spec, true, nil)
	require.ErrorIs(t, err, errReviewedRefExpansionForbidden)
}
