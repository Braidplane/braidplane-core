package projectssvc

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/fakes"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/projects"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
)

type backendReplacement struct {
	svc                           *service
	params                        model.SetProjectPipelineBackend
	saved                         projects.Project
	source                        datasourcessvc.DataSource
	lookupErr, sourceErr, authErr error
	auth                          *datasourcessvc.GitExecutionAuth
	manager                       recordingRepositoryManager
	executor                      projectBackendSnapshotExecutor
}

func newBackendReplacement(t *testing.T) *backendReplacement {
	t.Helper()
	f := &backendReplacement{
		saved: projects.Project{
			Slug: "sales", UpdatedAt: time.Unix(100, 0),
			PipelineBackendDataSourceSlug: pointerTo(slug.Slug("original")), PipelineBackendRepo: pointerTo("github.com/acme/original"),
			PipelineBackendTrackedBranch: pointerTo("stable"), PipelineBackendPipelineDir: pointerTo("jobs"),
		},
		source: datasourcessvc.DataSource{
			Slug: "connection", IsActive: true, Type: model.DataSourceTypeGithub,
			Config:     []byte(`{"repository":{"web_url":"https://github.com/acme/source"}}`),
			Credential: &credentialssvc.CredentialMetadata{Slug: "access", Kind: credentialssvc.CredentialKindStaticSecret, Status: credentialssvc.CredentialStatusActive, UpdatedAt: time.Unix(90, 0)},
		},
		params: model.SetProjectPipelineBackend{
			DataSourceSlug: "connection", TrackedBranch: "main", PipelineDir: "pipelines",
			Mode: model.SetProjectPipelineBackendModeAdoptExisting, ProviderOwner: "acme", RepositoryName: "new-repo",
		},
	}
	f.svc = &service{
		txm: testutil.FakeTransactionManager{}, repositoryManager: &f.manager, remoteGitExecutor: &f.executor, remoteGitMaxBytes: 1024,
		projectsRepo: &fakeProjectsRepo{
			findBySlugFn: func(_ context.Context, _ postgres.DBTX, org, project slug.Slug) (*projects.Project, error) {
				require.Equal(t, slug.Slug("acme"), org)
				require.Equal(t, f.saved.Slug, project)
				return &f.saved, f.lookupErr
			},
			setBackendFn: func(context.Context, postgres.DBTX, *projects.SetPipelineBackendParams) error {
				t.Error("rejected replacement attempted to overwrite the saved backend")
				return errUnexpectedProjectRepoCall
			},
			clearBackendFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) error {
				t.Error("rejected replacement attempted to clear the saved backend")
				return errUnexpectedProjectRepoCall
			},
		},
		dataSourcesService: &fakes.DataSourceService{
			FindBySlugFn: func(_ context.Context, org, source slug.Slug) (*datasourcessvc.DataSource, error) {
				require.Equal(t, slug.Slug("acme"), org)
				require.Equal(t, f.source.Slug, source)
				return &f.source, f.sourceErr
			},
			ResolveGitExecutionAuthFn: func(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.GitExecutionAuth, error) {
				return f.auth, f.authErr
			},
		},
	}
	previous := toProject(&f.saved).PipelineBackend
	t.Cleanup(func() { require.Equal(t, previous, toProject(&f.saved).PipelineBackend) })
	return f
}

func TestBackendReplacementRejectsInvalidSelection(t *testing.T) {
	t.Parallel()
	failure := fmt.Errorf("lookup failed")
	for _, tc := range []struct {
		name   string
		change func(*backendReplacement)
		want   error
	}{
		{"missing source", func(f *backendReplacement) { f.params.DataSourceSlug = "" }, xerror.ValidationFailed()},
		{"full ref", func(f *backendReplacement) { f.params.TrackedBranch = "refs/heads/main" }, ErrPipelineBackendTrackedBranchInvalid},
		{"commit", func(f *backendReplacement) { f.params.TrackedBranch = "0123456789012345678901234567890123456789" }, ErrPipelineBackendTrackedBranchInvalid},
		{"escaping path", func(f *backendReplacement) { f.params.PipelineDir = "../jobs" }, xerror.InvalidInput(xerror.Project)},
		{"missing mode", func(f *backendReplacement) { f.params.Mode = model.SetProjectPipelineBackendModeUnknown }, xerror.ValidationFailed()},
		{"project unavailable", func(f *backendReplacement) {
			f.params.ExpectedProjectUpdatedAt = &f.saved.UpdatedAt
			f.lookupErr = failure
		}, failure},
		{"source unavailable", func(f *backendReplacement) { f.sourceErr = failure }, failure},
		{"read only", func(f *backendReplacement) { f.source.ReadOnly = true }, ErrPipelineBackendReadOnly},
		{"non git", func(f *backendReplacement) { f.source.Type = "sql" }, ErrPipelineBackendDataSourceTypeNotAllowed},
		{"repository changed", func(f *backendReplacement) { f.params.ExpectedRepository = "github.com/acme/other" }, xerror.AlreadyExists(xerror.Project)},
		{"snapshot limit missing", func(f *backendReplacement) { f.svc.remoteGitMaxBytes = 0 }, xerror.ExecutionUnavailable()},
		{"auth failed", func(f *backendReplacement) { f.authErr = failure }, failure},
		{"auth missing", func(*backendReplacement) {}, ErrPipelineBackendDataSourceUnavailable},
		{"invalid auth config", func(f *backendReplacement) { f.auth = &datasourcessvc.GitExecutionAuth{ConfigJSON: []byte("{")} }, xerror.InvalidInput(xerror.DataSource)},
		{"managed auth failed", func(f *backendReplacement) {
			f.source.Config = []byte(`{"repository":{"id":"3","web_url":"https://github.com/acme/source"}}`)
			f.authErr = failure
		}, failure},
		{"managed authority missing", func(f *backendReplacement) {
			f.source.Config = []byte(`{"repository":{"id":"3","web_url":"https://github.com/acme/source"}}`)
		}, pipelinesvc.ErrPipelineProposalAuthorityDenied},
		{"managed authority incomplete", func(f *backendReplacement) {
			f.source.Config = []byte(`{"repository":{"id":"3","web_url":"https://github.com/acme/source"}}`)
			f.auth = &datasourcessvc.GitExecutionAuth{GitHubProposalAuthority: &datasourcessvc.GitHubProposalAuthority{}}
		}, xerror.InvalidInput(xerror.Pipeline)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newBackendReplacement(t)
			tc.change(f)
			got, err := f.svc.SetProjectPipelineBackend(t.Context(), "acme", "sales", f.params)
			require.ErrorIs(t, err, tc.want)
			require.Nil(t, got)
			require.Zero(t, f.executor.request)
			require.Zero(t, f.manager.bootstrapCalls)
		})
	}
}

func TestDelegatedBackendReplacementRequiresBoundAdoption(t *testing.T) {
	t.Parallel()
	f := newBackendReplacement(t)
	ctx := authorization.WithDelegatedPrincipal(t.Context(), authorization.DelegatedPrincipal{Organization: "acme", User: "reviewer"}, nil, func(context.Context, postgres.DBTX) error { return nil })
	require.False(t, ServiceWithLogging{_base: f.svc}.SupportsDelegatedBackendAdoption())
	for _, tc := range []struct {
		repo, digest string
		want         error
	}{
		{"", "", authorization.ErrQueuedDelegationDenied},
		{"github.com/acme/source", "review", authorization.ErrQueuedDelegationDenied},
		{"github.com/acme/other", "", ErrPipelineBackendDataSourceChanged},
		{"github.com/acme/source", "", authorization.ErrQueuedDelegationDenied},
	} {
		f.params.ExpectedRepository = tc.repo
		f.params.TemplateReviewDigest = tc.digest
		got, err := f.svc.SetProjectPipelineBackend(ctx, "acme", "sales", f.params)
		require.ErrorIs(t, err, tc.want)
		require.Nil(t, got)
	}
	require.Zero(t, f.executor.request)
}

func TestBackendReplacementChecksLockedRevisionAndCommit(t *testing.T) {
	t.Parallel()
	f := newBackendReplacement(t)
	f.auth = &datasourcessvc.GitExecutionAuth{ConfigJSON: []byte(`{"repo_url":"https://github.com/acme/source"}`)}
	f.executor.snapshot = &pipelinegit.RemoteSourceSnapshot{SourceRepo: pointerTo("github.com/acme/source")}
	_, err := f.svc.SetProjectPipelineBackend(t.Context(), "acme", "sales", f.params)
	require.ErrorIs(t, err, ErrPipelineBackendReconcileFailed)
	f.executor.snapshot.LastAppliedCommit = pointerTo("abc123")
	expected := f.saved.UpdatedAt
	f.params.ExpectedProjectUpdatedAt = &expected
	f.svc.projectsRepo.(*fakeProjectsRepo).findBySlugFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*projects.Project, error) {
		current := f.saved
		if f.executor.request.DataSourceSlug != "" {
			current.UpdatedAt = expected.Add(time.Second)
		}
		return &current, nil
	}
	f.executor.request = pipelinegit.RemoteSourceRequest{}
	got, err := f.svc.SetProjectPipelineBackend(t.Context(), "acme", "sales", f.params)
	require.ErrorIs(t, err, ErrPipelineBackendProjectChanged)
	require.Nil(t, got)
	require.Equal(t, slug.Slug("connection"), f.executor.request.DataSourceSlug)
}
