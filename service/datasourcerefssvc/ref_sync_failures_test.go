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

func TestRefSyncRejectsInvalidRequirementsBeforePruning(t *testing.T) {
	t.Parallel()
	missingOwner := newPipelineWithLogicalRef("users")
	missingOwner.Metadata.Slug = ""
	badQuery := newPipelineWithLogicalRef("users")
	badQuery.Steps[0].Query.OperationType = "unsupported"
	_, badSink := expansionFixture()
	badSink.Steps[1].Sink.OperationType = "unsupported"
	_, conflict := expansionFixture()
	conflict.Steps[0].Query.OperationType = "sql"
	for _, tc := range []struct {
		name  string
		spec  *pipelinespec.Pipeline
		want  error
		field string
	}{
		{"missing spec", nil, ErrInvalidDataSourceRefInput, ""},
		{"missing owner", missingOwner, ErrInvalidDataSourceRefInput, ""},
		{"unknown query", badQuery, ErrDataSourceRefIncompatible, "steps[0].query"},
		{"unknown sink", badSink, ErrDataSourceRefIncompatible, "steps[1].sink"},
		{"conflicting families", conflict, ErrDataSourceRefIncompatible, "steps[0].query"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo, _ := expansionFixture()
			var log refAuditLog
			svc := New(testutil.FakeTransactionManager{}, repo, &fakeDataSourcesService{}, eventtest.NewProducer(&log))
			ctx := t.Context()
			result, err := svc.ReconcilePipelineDataSourceRefs(ctx, "acme", "ops", tc.spec, model.UserEventActor("alice"))
			require.Nil(t, result)
			require.ErrorIs(t, err, tc.want)
			diag, ok := AsResolutionDiagnostic(err)
			require.Equal(t, tc.field != "", ok)
			require.Equal(t, tc.field, diag.Field)
			for _, caller := range []context.Context{ctx, expansionContext(ctx, expansionPolicy{}, "previewPipelineDeployment")} {
				out, err := svc.PreviewPipelineDataSourceRefs(caller, "acme", "ops", "dev", tc.spec, tc.spec, false, nil)
				require.Nil(t, out)
				require.ErrorIs(t, err, tc.want)
			}
			require.Len(t, repo.refs, 1)
			require.Empty(t, log)
		})
	}
}

func TestRefSyncRetainsProtectedStaleMapping(t *testing.T) {
	t.Parallel()
	repo, spec := expansionFixture()
	repo.protectedBindingEnvs = []model.ProjectEnvironmentProtection{{EnvironmentSlug: "dev", Protected: true}}
	spec.Steps = nil
	var log refAuditLog
	svc := New(testutil.FakeTransactionManager{}, repo, &fakeDataSourcesService{}, eventtest.NewProducer(&log))
	actor := model.UserEventActor("alice")
	result, err := svc.ReconcilePipelineDataSourceRefs(t.Context(), "acme", "ops", spec, actor)
	require.Nil(t, result)
	require.ErrorIs(t, err, ErrInvalidDataSourceRefInput)
	require.ErrorContains(t, err, "protected environment dev")
	require.Contains(t, repo.refs, refKey(defaultTestPipelineSlug, "users"))
	require.Equal(t, slug.Slug("users-api"), repo.bindings[bindingKey("dev", "users")].DataSourceSlug)
	require.Empty(t, log)
	repo.protectedBindingEnvs = nil
	require.NoError(t, svc.DeleteDataSourceRefsForPipeline(t.Context(), "acme", "ops", defaultTestPipelineSlug, actor))
	require.Empty(t, repo.refs)
	require.Len(t, log, 1)
	require.Equal(t, model.EventActionDelete, log[0].Action)
	require.Equal(t, defaultTestPipelineSlug.String(), log[0].Metadata["pipeline_slug"])
	require.Equal(t, "users", log[0].Metadata["data_source_ref_slug"])
}

func TestRefSyncStopsAtFailedExpansion(t *testing.T) {
	t.Parallel()
	repo, spec := expansionFixture()
	spec.Steps = append(spec.Steps, newPipelineWithLogicalRef("accounts").Steps[0])
	spec.Steps[2].Slug = "read-accounts"
	repo.bindings[bindingKey("dev", "users")].DataSourceReadOnly = true
	repo.refs[refKey(defaultTestPipelineSlug, "stale")] = newTestDataSourceRef("stale", model.DataSourceTypeHTTP, model.DataSourceRefCapabilityPipelineSource)
	var log refAuditLog
	svc := New(testutil.FakeTransactionManager{}, repo, &fakeDataSourcesService{}, eventtest.NewProducer(&log))
	result, err := svc.ReconcilePipelineDataSourceRefs(t.Context(), "acme", "ops", spec, model.UserEventActor("alice"))
	require.Nil(t, result)
	require.ErrorIs(t, err, datasourcessvc.ErrDataSourceReadOnly)
	diag, ok := AsResolutionDiagnostic(err)
	require.True(t, ok)
	require.Equal(t, "steps[1].sink", diag.Field)
	require.Equal(t, slug.Slug("users"), diag.DataSourceRefSlug)
	require.Contains(t, repo.refs, refKey(defaultTestPipelineSlug, "stale"))
	require.Equal(t, []model.DataSourceRefCapability{model.DataSourceRefCapabilityPipelineSource}, repo.refs[refKey(defaultTestPipelineSlug, "users")].RequiredCapabilities)
	// The fake records enqueue attempts inside the transaction, not committed events.
	require.Len(t, log, 1)
	require.Equal(t, model.EventActionCreate, log[0].Action)
	require.Equal(t, "accounts", log[0].Metadata["data_source_ref_slug"])
}

type refWriteFailure struct {
	*fakeDataSourceRefsRepository
	err error
}

func (r refWriteFailure) CreateDataSourceRef(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, datasourcerefs.CreateDataSourceRefParams) (*datasourcerefs.DataSourceRef, error) {
	return nil, r.err
}

func (r refWriteFailure) UpdateDataSourceRef(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, slug.Slug, datasourcerefs.UpdateDataSourceRefParams) (*datasourcerefs.DataSourceRef, error) {
	return nil, r.err
}

func (r refWriteFailure) DeleteDataSourceRef(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, slug.Slug) error {
	return r.err
}

func (r refWriteFailure) UpsertEnvironmentBinding(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, slug.Slug, slug.Slug, datasourcerefs.UpsertEnvironmentBindingParams) (*datasourcerefs.DataSourceBinding, error) {
	return nil, r.err
}

func (r refWriteFailure) DeleteEnvironmentBinding(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, slug.Slug, slug.Slug) error {
	return r.err
}

func TestRefSyncWriteFailuresDoNotPublishEvents(t *testing.T) {
	t.Parallel()
	repo, spec := expansionFixture()
	failure := xerror.Unexpected().Detail("write rejected")
	var log refAuditLog
	svc := New(testutil.FakeTransactionManager{Tx: &struct{ postgres.DBTX }{}}, refWriteFailure{repo, failure}, replacementBindingTarget(), eventtest.NewProducer(&log))
	ctx := t.Context()
	actor := model.UserEventActor("alice")
	const pipeline = defaultTestPipelineSlug
	created, createErr := svc.SyncPipelineDataSourceRefs(ctx, "acme", "ops", newPipelineWithLogicalRef("new-ref"), actor)
	require.Nil(t, created)
	require.ErrorIs(t, createErr, failure)
	for _, plan := range []*pipelinespec.Pipeline{spec, {Metadata: spec.Metadata}} {
		result, err := svc.ReconcilePipelineDataSourceRefs(ctx, "acme", "ops", plan, actor)
		require.Nil(t, result)
		require.ErrorIs(t, err, failure)
	}
	review, err := svc.PreviewPipelineDataSourceRefs(expansionContext(ctx, expansionPolicy{}, "deployPipeline"), "acme", "ops", "dev", spec, spec, true, nil)
	require.NoError(t, err)
	result, err := svc.ApplyReviewedRefExpansions(ctx, "acme", "ops", pipeline, review.ReviewedRefExpansions, actor)
	require.Nil(t, result)
	require.ErrorIs(t, err, failure)
	ref, err := svc.UpdateDataSourceRef(ctx, "acme", "ops", pipeline, "users", model.UpdateDataSourceRef{Name: "Changed", DataSourceType: model.DataSourceTypeHTTP, RequiredCapabilities: []model.DataSourceRefCapability{model.DataSourceRefCapabilityPipelineSource}}, actor)
	require.Nil(t, ref)
	require.ErrorIs(t, err, failure)
	require.ErrorIs(t, svc.DeleteDataSourceRef(ctx, "acme", "ops", pipeline, "users", actor), failure)
	binding, err := svc.UpsertEnvironmentBinding(ctx, "acme", "ops", pipeline, "dev", "users", model.UpsertDataSourceBinding{DataSourceSlug: "replacement"}, actor)
	require.Nil(t, binding)
	require.ErrorIs(t, err, failure)
	require.ErrorIs(t, svc.DeleteEnvironmentBinding(ctx, "acme", "ops", pipeline, "dev", "users", nil, actor), failure)
	require.Equal(t, slug.Slug("users-api"), repo.bindings[bindingKey("dev", "users")].DataSourceSlug)
	require.Empty(t, log)
}

func TestRefSyncRequiresAuditForEachChange(t *testing.T) {
	t.Parallel()
	failure := xerror.Unexpected().Detail("audit unavailable")
	_, spec := expansionFixture()
	createSvc := New(testutil.FakeTransactionManager{}, newFakeDataSourceRefsRepository(testServiceConfig{}), &fakeDataSourcesService{}, eventtest.NewProducer(failingEventRecorder{err: failure}))
	created, err := createSvc.SyncPipelineDataSourceRefs(t.Context(), "acme", "ops", newPipelineWithLogicalRef("new-ref"), model.UserEventActor("alice"))
	require.Nil(t, created)
	require.ErrorIs(t, err, failure)
	for _, plan := range []*pipelinespec.Pipeline{spec, {Metadata: spec.Metadata}} {
		repo, _ := expansionFixture()
		svc := New(testutil.FakeTransactionManager{}, repo, &fakeDataSourcesService{}, eventtest.NewProducer(failingEventRecorder{err: failure}))
		result, err := svc.ReconcilePipelineDataSourceRefs(t.Context(), "acme", "ops", plan, model.UserEventActor("alice"))
		require.Nil(t, result)
		require.ErrorIs(t, err, failure)
	}
	repo, _ := expansionFixture()
	svc := New(testutil.FakeTransactionManager{}, repo, &fakeDataSourcesService{}, eventtest.NewProducer(failingEventRecorder{err: failure}))
	require.ErrorIs(t, svc.DeleteEnvironmentBinding(t.Context(), "acme", "ops", defaultTestPipelineSlug, "dev", "users", nil, model.UserEventActor("alice")), failure)
}

type expansionBindingFailure struct {
	*fakeDataSourceRefsRepository
	lockErr, readErr error
}

func (r expansionBindingFailure) LockReviewedRefBindings(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, slug.Slug) error {
	return r.lockErr
}

func (r expansionBindingFailure) ListEnvironmentBindingsForDataSourceRef(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, slug.Slug) ([]*datasourcerefs.DataSourceBinding, error) {
	return nil, r.readErr
}

func TestRefSyncCannotExpandWithoutBindingSnapshot(t *testing.T) {
	t.Parallel()
	repo, spec := expansionFixture()
	failure := xerror.Unexpected().Detail("binding snapshot unavailable")
	var log refAuditLog
	lockErr := xerror.New(xerror.KindInternal, "LOCK_FAILED", "binding lock unavailable")
	svc := New(testutil.FakeTransactionManager{}, expansionBindingFailure{repo, lockErr, failure}, &fakeDataSourcesService{}, eventtest.NewProducer(&log))
	ctx := t.Context()
	actor := model.UserEventActor("alice")
	for _, confirm := range []bool{false, true} {
		caller := expansionContext(ctx, expansionPolicy{}, "deployPipeline")
		out, err := svc.PreviewPipelineDataSourceRefs(caller, "acme", "ops", "dev", spec, spec, confirm, nil)
		if confirm {
			require.ErrorIs(t, err, lockErr)
		} else {
			require.ErrorIs(t, err, failure)
		}
		require.Nil(t, out)
	}
	result, err := svc.SyncPipelineDataSourceRefs(ctx, "acme", "ops", spec, actor)
	require.ErrorIs(t, err, failure)
	require.Nil(t, result)
	ref, err := svc.UpdateDataSourceRef(ctx, "acme", "ops", defaultTestPipelineSlug, "users", model.UpdateDataSourceRef{
		Name: "Users", DataSourceType: model.DataSourceTypeHTTP,
		RequiredCapabilities: []model.DataSourceRefCapability{model.DataSourceRefCapabilityPipelineSource, model.DataSourceRefCapabilityPipelineSink},
	}, actor)
	require.ErrorIs(t, err, failure)
	require.Nil(t, ref)
	require.Equal(t, []model.DataSourceRefCapability{model.DataSourceRefCapabilityPipelineSource}, repo.refs[refKey(defaultTestPipelineSlug, "users")].RequiredCapabilities)
	require.Empty(t, log)
}
