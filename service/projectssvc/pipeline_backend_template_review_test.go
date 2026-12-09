package projectssvc

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/fakes"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/projects"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
)

func TestPipelineBackendTemplateReviewBindsSavedStateWithoutOpeningGitHub(t *testing.T) {
	t.Parallel()
	project := projects.Project{Slug: "default", Name: "Default", CreatedAt: time.Unix(100, 0), UpdatedAt: time.Unix(200, 0)}
	source := datasourcessvc.DataSource{
		Slug: "github-connection", Type: model.DataSourceTypeGithub, IsActive: true, ConnectionRevision: 3,
		CreatedAt: time.Unix(110, 0), UpdatedAt: time.Unix(210, 0),
		Config: []byte(`{"repository":{"web_url":"https://github.com/acme/connection"}}`),
		Credential: &credentialssvc.CredentialMetadata{
			Slug: "credential", Kind: credentialssvc.CredentialKindStaticSecret, Status: credentialssvc.CredentialStatusActive,
			UpdatedAt: time.Unix(310, 0),
		},
	}
	manager := &recordingRepositoryManager{}
	svc := service{
		txm: testutil.FakeTransactionManager{}, repositoryManager: manager,
		projectsRepo: &fakeProjectsRepo{
			findBySlugFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*projects.Project, error) {
				return &project, nil
			},
		},
		dataSourcesService: &fakes.DataSourceService{
			FindBySlugFn: func(_ context.Context, org, sourceSlug slug.Slug) (*datasourcessvc.DataSource, error) {
				require.Equal(t, slug.Slug("acme"), org)
				require.Equal(t, source.Slug, sourceSlug)
				return &source, nil
			},
			ResolveGitExecutionAuthFn: func(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.GitExecutionAuth, error) {
				t.Error("review must not resolve provider credentials")
				return nil, errUnexpectedProjectRepoCall
			},
		},
	}
	params := model.SetProjectPipelineBackend{
		DataSourceSlug: source.Slug, ProviderOwner: "acme", RepositoryName: "fresh-pipelines",
		TrackedBranch: "main", PipelineDir: "pipelines",
	}
	review := func(params model.SetProjectPipelineBackend) PipelineBackendTemplateReview {
		t.Helper()
		value, err := svc.ReviewPipelineBackendTemplate(t.Context(), "acme", project.Slug, params)
		require.NoError(t, err)
		return value
	}
	require.False(t, svc.SupportsPipelineBackendTemplateReview())
	_, unavailable := svc.ReviewPipelineBackendTemplate(t.Context(), "acme", project.Slug, params)
	require.ErrorContains(t, unavailable, "repository template review is unavailable")
	require.Zero(t, manager.bootstrapCalls)
	svc.remoteGitExecutor = &projectBackendSnapshotExecutor{}
	svc.remoteGitMaxBytes = 1024
	initial := review(params)
	require.Regexp(t, `^sha256:[0-9a-f]{64}$`, initial.Digest)
	require.Equal(t, initial, review(params))
	require.False(t, initial.ReplacesBackend)

	otherRepo := params
	otherRepo.RepositoryName = "another-pipeline"
	require.NotEqual(t, initial.Digest, review(otherRepo).Digest)

	project.UpdatedAt = project.UpdatedAt.Add(time.Second)
	changedProject := review(params)
	require.NotEqual(t, initial.Digest, changedProject.Digest)

	source.Credential.UpdatedAt = source.Credential.UpdatedAt.Add(time.Second)
	require.NotEqual(t, changedProject.Digest, review(params).Digest)
	require.Zero(t, manager.bootstrapCalls)

	params.Mode = model.SetProjectPipelineBackendModeCreateFromTemplate
	params.TemplateReviewDigest = initial.Digest
	_, err := svc.SetProjectPipelineBackend(t.Context(), "acme", project.Slug, params)
	require.ErrorIs(t, err, ErrPipelineBackendProjectChanged)
	require.Zero(t, manager.bootstrapCalls)
	params.TemplateReviewDigest = review(params).Digest
	_, err = svc.SetProjectPipelineBackend(t.Context(), "acme", project.Slug, params)
	require.ErrorIs(t, err, errUnexpectedProjectRepoCall)
	require.Equal(t, 1, manager.bootstrapCalls)

	source.Config = []byte(`{"repository":{"id":"13","web_url":"https://github.com/acme/connection"}}`)
	_, err = svc.ReviewPipelineBackendTemplate(t.Context(), "acme", project.Slug, params)
	require.ErrorIs(t, err, pipelinegit.ErrRepositoryBootstrapUnsupported)
}
