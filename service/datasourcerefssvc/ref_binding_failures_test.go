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
	"github.com/Braidplane/braidplane-core/postgres/datasourcerefs"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

func replacementBindingTarget() *fakeDataSourcesService {
	return &fakeDataSourcesService{items: map[string]*datasourcessvc.DataSource{
		"replacement": {Slug: "replacement", Type: model.DataSourceTypeHTTP, IsActive: true},
	}}
}

func TestRefBindingRejectsStaleContracts(t *testing.T) {
	t.Parallel()
	repo, _ := expansionFixture()
	var log refAuditLog
	svc := New(testutil.FakeTransactionManager{}, repo, &fakeDataSourcesService{}, eventtest.NewProducer(&log))
	ctx := t.Context()
	actor := model.UserEventActor("alice")
	const pipeline = defaultTestPipelineSlug
	for _, tc := range []struct {
		name  string
		input model.NewDataSourceRef
		want  error
	}{
		{"empty", model.NewDataSourceRef{}, ErrInvalidDataSourceRefInput},
		{"invalid slug", model.NewDataSourceRef{Name: "Users", Slug: "bad slug", DataSourceType: model.DataSourceTypeHTTP, RequiredCapabilities: []model.DataSourceRefCapability{model.DataSourceRefCapabilityPipelineSource}}, ErrInvalidDataSourceRefInput},
		{"duplicate", model.NewDataSourceRef{Name: "Users", Slug: "users", DataSourceType: model.DataSourceTypeHTTP, RequiredCapabilities: []model.DataSourceRefCapability{model.DataSourceRefCapabilityPipelineSource}}, ErrDataSourceRefSlugTaken},
		{"unsupported capability", model.NewDataSourceRef{Name: "Users", DataSourceType: model.DataSourceTypeHTTP, RequiredCapabilities: []model.DataSourceRefCapability{99}}, ErrInvalidDataSourceRefInput},
		{"unknown connector", model.NewDataSourceRef{Name: "Users", DataSourceType: "unknown-co/feed", RequiredCapabilities: []model.DataSourceRefCapability{model.DataSourceRefCapabilityPipelineSource}}, ErrDataSourceRefIncompatible},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ref, err := svc.CreateDataSourceRef(ctx, "acme", "ops", pipeline, tc.input, actor)
			require.Nil(t, ref)
			require.ErrorIs(t, err, tc.want)
		})
	}
	ref, err := svc.UpdateDataSourceRef(ctx, "acme", "ops", pipeline, "users", model.UpdateDataSourceRef{}, actor)
	require.Nil(t, ref)
	require.ErrorIs(t, err, ErrInvalidDataSourceRefInput)
	update := model.UpdateDataSourceRef{Name: "Replacement", DataSourceType: "unknown-co/feed", RequiredCapabilities: []model.DataSourceRefCapability{model.DataSourceRefCapabilityPipelineSource}}
	ref, err = svc.UpdateDataSourceRef(ctx, "acme", "ops", pipeline, "users", update, actor)
	require.Nil(t, ref)
	require.ErrorIs(t, err, ErrDataSourceRefIncompatible)
	update.DataSourceType = model.DataSourceTypeHTTP
	ref, err = svc.UpdateDataSourceRef(ctx, "acme", "ops", pipeline, "missing", update, actor)
	require.Nil(t, ref)
	require.ErrorIs(t, err, ErrDataSourceRefNotFound)
	require.ErrorIs(t, svc.DeleteDataSourceRef(ctx, "acme", "ops", pipeline, "missing", actor), ErrDataSourceRefNotFound)
	require.Len(t, repo.refs, 1)
	require.Equal(t, "users", repo.refs[refKey(pipeline, "users")].Name)
	require.Empty(t, log)
}

func TestRefBindingDisabledEnvironmentRetainsMapping(t *testing.T) {
	t.Parallel()
	repo, _ := expansionFixture()
	var log refAuditLog
	svc := New(testutil.FakeTransactionManager{}, repo, replacementBindingTarget(), eventtest.NewProducer(&log))
	ctx := t.Context()
	actor := model.UserEventActor("alice")
	const pipeline = defaultTestPipelineSlug
	upsert := func(ref, source slug.Slug, want error) {
		t.Helper()
		got, err := svc.UpsertEnvironmentBinding(ctx, "acme", "ops", pipeline, "dev", ref, model.UpsertDataSourceBinding{DataSourceSlug: source}, actor)
		require.Nil(t, got)
		require.ErrorIs(t, err, want)
	}
	upsert("users", "", ErrInvalidDataSourceRefInput)
	upsert("users", "missing", datasourcessvc.ErrDataSourceNotFound)
	upsert("missing", "replacement", ErrDataSourceRefNotFound)
	require.ErrorIs(t, svc.DeleteEnvironmentBinding(ctx, "acme", "ops", pipeline, "dev", "missing", nil, actor), ErrDataSourceBindingNotFound)
	repo.projectEnvEnabled = false
	upsert("users", "replacement", ErrProjectEnvironmentNotEnabled)
	require.ErrorIs(t, svc.DeleteEnvironmentBinding(ctx, "acme", "ops", pipeline, "dev", "users", nil, actor), ErrProjectEnvironmentNotEnabled)
	binding, err := svc.GetEnvironmentBinding(ctx, "acme", "ops", pipeline, "dev", "users")
	require.Nil(t, binding)
	require.ErrorIs(t, err, ErrProjectEnvironmentNotEnabled)
	page, err := svc.ListEnvironmentBindings(ctx, "acme", "ops", "dev", model.ListRequest{})
	require.Empty(t, page.Items)
	require.ErrorIs(t, err, ErrProjectEnvironmentNotEnabled)
	out, err := svc.ResolvePipelineDataSourceRefs(ctx, "acme", "ops", "dev", newPipelineWithLogicalRef("users"))
	require.Nil(t, out)
	require.ErrorIs(t, err, ErrProjectEnvironmentNotEnabled)
	require.Equal(t, slug.Slug("users-api"), repo.bindings[bindingKey("dev", "users")].DataSourceSlug)
	require.Empty(t, log)
}

func TestRefBindingResolutionRejectsDrift(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		change func(*model.DataSourceBinding, *pipelinespec.Pipeline)
		want   error
		field  string
	}{
		{"inactive", func(b *model.DataSourceBinding, _ *pipelinespec.Pipeline) { b.DataSourceActive = false }, ErrDataSourceBindingUnavailable, "steps[0].query"},
		{"unknown operation", func(_ *model.DataSourceBinding, p *pipelinespec.Pipeline) {
			p.Steps[0].Query.OperationType = "unsupported"
		}, ErrDataSourceRefIncompatible, "steps[0].query"},
		{"missing sink capability", func(b *model.DataSourceBinding, _ *pipelinespec.Pipeline) {
			b.RequiredCapabilities = b.RequiredCapabilities[:1]
		}, ErrDataSourceRefIncompatible, "steps[1].sink"},
		{"read only sink", func(b *model.DataSourceBinding, _ *pipelinespec.Pipeline) { b.DataSourceReadOnly = true }, datasourcessvc.ErrDataSourceReadOnly, "steps[1].sink"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo, spec := expansionFixture()
			binding := repo.bindings[bindingKey("dev", "users")]
			binding.RequiredCapabilities = append(binding.RequiredCapabilities, model.DataSourceRefCapabilityPipelineSink)
			tc.change(binding, spec)
			svc := New(testutil.FakeTransactionManager{}, repo, &fakeDataSourcesService{}, eventtest.NewProducer(nil))
			out, err := svc.ResolvePipelineDataSourceRefs(t.Context(), "acme", "ops", "dev", spec)
			require.Nil(t, out)
			require.ErrorIs(t, err, tc.want)
			diag, ok := AsResolutionDiagnostic(err)
			require.True(t, ok)
			require.Equal(t, tc.field, diag.Field)
			require.Equal(t, slug.Slug("users-api"), diag.ResolvedDataSourceSlug)
			require.Equal(t, slug.Slug("users"), spec.Steps[0].Query.DataSourceSlug)
		})
	}
}

type refReadFailure struct {
	*fakeDataSourceRefsRepository
	err error
}

func (r refReadFailure) ListDataSourceRefs(context.Context, postgres.DBTX, slug.Slug, slug.Slug, model.ListRequest) ([]*datasourcerefs.DataSourceRef, error) {
	return nil, r.err
}

func (r refReadFailure) ListEnvironmentBindings(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, model.ListRequest) ([]*datasourcerefs.DataSourceBinding, error) {
	return nil, r.err
}

func (r refReadFailure) ListDataSourceRefsByPipeline(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug) ([]*datasourcerefs.DataSourceRef, error) {
	return nil, r.err
}

func (r refReadFailure) FindDataSourceRefBySlug(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*datasourcerefs.DataSourceRef, error) {
	return nil, r.err
}

func TestRefBindingLookupFailureIsNotAbsence(t *testing.T) {
	t.Parallel()
	repo, spec := expansionFixture()
	failure := xerror.Unexpected().Detail("read unavailable")
	var log refAuditLog
	svc := New(testutil.FakeTransactionManager{}, refReadFailure{repo, failure}, replacementBindingTarget(), eventtest.NewProducer(&log))
	ctx := t.Context()
	actor := model.UserEventActor("alice")
	refs, err := svc.ListDataSourceRefs(ctx, "acme", "ops", model.ListRequest{})
	require.ErrorIs(t, err, failure)
	require.Empty(t, refs.Items)
	bindings, err := svc.ListEnvironmentBindings(ctx, "acme", "ops", "dev", model.ListRequest{})
	require.ErrorIs(t, err, failure)
	require.Empty(t, bindings.Items)
	for _, caller := range []context.Context{ctx, expansionContext(ctx, expansionPolicy{}, "previewPipelineDeployment")} {
		out, err := svc.PreviewPipelineDataSourceRefs(caller, "acme", "ops", "dev", spec, spec, false, nil)
		require.Nil(t, out)
		require.ErrorIs(t, err, failure)
	}
	result, err := svc.SyncPipelineDataSourceRefs(ctx, "acme", "ops", spec, actor)
	require.Nil(t, result)
	require.ErrorIs(t, err, failure)
	require.ErrorIs(t, svc.DeleteDataSourceRefsForPipeline(ctx, "acme", "ops", defaultTestPipelineSlug, actor), failure)
	require.ErrorIs(t, svc.DeleteDataSourceRef(ctx, "acme", "ops", defaultTestPipelineSlug, "users", actor), failure)
	binding, err := svc.UpsertEnvironmentBinding(ctx, "acme", "ops", defaultTestPipelineSlug, "dev", "users", model.UpsertDataSourceBinding{DataSourceSlug: "replacement"}, actor)
	require.Nil(t, binding)
	require.ErrorIs(t, err, failure)
	require.Empty(t, log)
}

func TestRefBindingResolutionRejectsIncompletePipeline(t *testing.T) {
	t.Parallel()
	svc := newTestService(t, testServiceConfig{})
	missingOwner := newPipelineWithLogicalRef("users")
	missingOwner.Metadata.Slug = ""
	missingInput := newPipelineWithLogicalRef("users")
	missingInput.Steps[0].Query.Parameters = map[string]any{"limit": "{{runtime.env.batch_size}}"}
	invalid := newPipelineWithLogicalRef("users")
	invalid.Steps[0].Query.Parameters = map[string]any{"limit": make(chan int)}
	for _, tc := range []struct {
		name   string
		plan   *pipelinespec.Pipeline
		detail string
	}{
		{"missing pipeline", nil, "pipeline is required"},
		{"missing owner", missingOwner, "metadata.slug"},
		{"missing variable", missingInput, "batch_size"},
		{"invalid parameter", invalid, "unsupported type"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := svc.ResolvePipelineDataSourceRefs(t.Context(), "acme", "ops", "dev", tc.plan)
			require.Nil(t, out)
			require.ErrorContains(t, err, tc.detail)
		})
	}
}

func TestRefBindingResolutionRequiresEachRead(t *testing.T) {
	t.Parallel()
	repo, spec := expansionFixture()
	spec.Steps = spec.Steps[:1]
	spec.Steps[0].Query.Parameters = map[string]any{"limit": "{{runtime.env.batch_size}}"}
	repo.runtimeVariableDefinitions = []model.RuntimeVariableDefinition{{Key: "batch_size", ValueType: model.RuntimeVariableValueTypeInteger, DefaultValue: new("100")}}
	repo.runtimeVariables = []model.RuntimeVariable{{Key: "batch_size", ValueType: model.RuntimeVariableValueTypeInteger, Value: "200"}}
	svc := New(testutil.FakeTransactionManager{}, repo, &fakeDataSourcesService{}, eventtest.NewProducer(nil))
	for _, kind := range []string{"project_environments", "runtime_variable_definitions", "environment_runtime_variables", "data_source_bindings", "datasources"} {
		t.Run(kind, func(t *testing.T) {
			ctx := expansionContext(t.Context(), expansionPolicy{denyKind: kind}, "deployPipeline")
			out, err := svc.ResolvePipelineDataSourceRefs(ctx, "acme", "ops", "dev", spec)
			require.Nil(t, out)
			require.ErrorContains(t, err, "Permission to read a pipeline input")
			require.Equal(t, slug.Slug("users"), spec.Steps[0].Query.DataSourceSlug)
		})
	}
	ctx := expansionContext(t.Context(), expansionPolicy{}, "deployPipeline")
	out, err := svc.ResolvePipelineDataSourceRefs(ctx, "acme", "ops", "dev", spec)
	require.NoError(t, err)
	require.Equal(t, slug.Slug("users-api"), out.Pipeline.Steps[0].Query.DataSourceSlug)
}

type unavailableBindingProtection struct {
	*fakeDataSourceRefsRepository
	err error
}

func (r unavailableBindingProtection) LockProtectedBindingEnvironmentsForDataSourceRef(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, slug.Slug) ([]model.ProjectEnvironmentProtection, error) {
	return nil, r.err
}

func (r unavailableBindingProtection) ListProtectedBindingEnvironmentsForDataSourceRef(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, slug.Slug) ([]model.ProjectEnvironmentProtection, error) {
	return nil, r.err
}

func (r unavailableBindingProtection) LockBindingEnvironmentProtection(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug) (*model.ProjectEnvironmentProtection, error) {
	return nil, r.err
}

func TestRefBindingProtectionFailurePreventsRemovalAndExpansion(t *testing.T) {
	t.Parallel()
	repo, spec := expansionFixture()
	failure := xerror.Unexpected().Detail("protection unavailable")
	var log refAuditLog
	svc := New(testutil.FakeTransactionManager{}, unavailableBindingProtection{repo, failure}, replacementBindingTarget(), eventtest.NewProducer(&log))
	ctx := t.Context()
	actor := model.UserEventActor("alice")
	const pipeline = defaultTestPipelineSlug
	for _, caller := range []context.Context{ctx, expansionContext(ctx, expansionPolicy{}, "previewPipelineDeployment")} {
		out, err := svc.PreviewPipelineDataSourceRefs(caller, "acme", "ops", "dev", spec, spec, false, nil)
		require.Nil(t, out)
		require.ErrorIs(t, err, failure)
	}
	require.ErrorIs(t, svc.DeleteDataSourceRefsForPipeline(ctx, "acme", "ops", pipeline, actor), failure)
	require.ErrorIs(t, svc.DeleteDataSourceRef(ctx, "acme", "ops", pipeline, "users", actor), failure)
	ref, err := svc.UpdateDataSourceRef(ctx, "acme", "ops", pipeline, "users", model.UpdateDataSourceRef{Name: "Changed", DataSourceType: model.DataSourceTypeHTTP, RequiredCapabilities: []model.DataSourceRefCapability{model.DataSourceRefCapabilityPipelineSource}}, actor)
	require.Nil(t, ref)
	require.ErrorIs(t, err, failure)
	binding, err := svc.UpsertEnvironmentBinding(ctx, "acme", "ops", pipeline, "dev", "users", model.UpsertDataSourceBinding{DataSourceSlug: "replacement"}, actor)
	require.Nil(t, binding)
	require.ErrorIs(t, err, failure)
	require.Equal(t, slug.Slug("users-api"), repo.bindings[bindingKey("dev", "users")].DataSourceSlug)
	require.Empty(t, log)
}
