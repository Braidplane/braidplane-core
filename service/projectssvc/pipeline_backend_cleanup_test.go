package projectssvc

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	"github.com/Braidplane/braidplane-core/pkg/queue"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/fakes"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/postgres/projects"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/worker/producer"
)

type backendCleanupStore struct {
	projectPipelineStore
	listErr error
}

func (s backendCleanupStore) List(_ context.Context, org, project slug.Slug, _ model.ListRequest) ([]*pipelines.PipelineSpec, error) {
	if org != "acme" || project != "sales" {
		return nil, errUnexpectedProjectRepoCall
	}
	if s.listErr != nil {
		return nil, s.listErr
	}
	return []*pipelines.PipelineSpec{
		{Slug: "local"},
		{Slug: "empty", SourcePath: pointerTo(" ")},
		{Slug: "sync", SourcePath: pointerTo(" jobs/sync.yaml ")},
		{Slug: "report", SourcePath: pointerTo("jobs/report.yaml")},
	}, nil
}

type backendCleanupQueue struct {
	producer.PipelineGitProducer
	calls []string
	err   error
}

func (q *backendCleanupQueue) EnqueueDeleteFile(_ context.Context, _ postgres.DBTX, org, source, pipeline slug.Slug, branch *string, path, message string) (queue.QueuedJob, error) {
	q.calls = append(q.calls, strings.Join([]string{org.String(), source.String(), pipeline.String(), *branch, path, message}, " "))
	return queue.QueuedJob{}, q.err
}

func TestBackendCleanupBeforeProjectDeletion(t *testing.T) {
	t.Parallel()
	failure := fmt.Errorf("cleanup failed")
	for _, tc := range []struct {
		name  string
		want  error
		count int
	}{
		{"lock failed", failure, 0},
		{"no backend", nil, 0},
		{"producer unavailable", xerror.ExecutionUnavailable(), 0},
		{"list failed", failure, 0},
		{"enqueue failed", failure, 1},
		{"remote files", nil, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newBackendReplacement(t)
			q := &backendCleanupQueue{}
			store := backendCleanupStore{}
			f.svc.pipelineGitProducer = q
			switch tc.name {
			case "lock failed":
				f.lookupErr = failure
			case "no backend":
				f.svc.projectsRepo.(*fakeProjectsRepo).findBySlugFn = func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*projects.Project, error) {
					return &projects.Project{Slug: "sales"}, nil
				}
			case "producer unavailable":
				f.svc.pipelineGitProducer = nil
			case "list failed":
				store.listErr = failure
			case "enqueue failed":
				q.err = failure
			}
			f.svc.pipelineStore = store
			f.svc.eventProducer = eventtest.NewProducer(&fakeProjectEventRecorder{})
			deleted := false
			f.svc.projectsRepo.(*fakeProjectsRepo).deleteFn = func(_ context.Context, _ postgres.DBTX, org, project slug.Slug) error {
				require.Equal(t, slug.Slug("acme"), org)
				require.Equal(t, slug.Slug("sales"), project)
				require.Len(t, q.calls, tc.count)
				deleted = true
				return nil
			}
			err := f.svc.DeleteProject(t.Context(), "acme", "sales", model.DeleteProjectOptions{CleanupRemote: true}, model.SystemEventActor())
			require.ErrorIs(t, err, tc.want)
			require.Equal(t, tc.want == nil, deleted)
			want := []string{"acme original sync stable jobs/sync.yaml delete pipeline sync", "acme original report stable jobs/report.yaml delete pipeline report"}
			require.Len(t, q.calls, tc.count)
			if tc.count > 0 {
				require.Equal(t, want[:tc.count], q.calls)
			}
		})
	}
}

func TestBackendCloneReleasesAuthAndCheckout(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	remote := filepath.Join(root, "remote")
	git := func(args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "git", args...)
		cmd.Dir = root
		cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + root, "GIT_CONFIG_NOSYSTEM=1"}
		out, err := cmd.Output()
		require.NoError(t, err, string(out))
		return strings.TrimSpace(string(out))
	}
	git("init", "-b", "main", remote)
	git("-C", remote, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test", "commit", "--allow-empty", "-m", "initial")
	head := git("-C", remote, "rev-parse", "HEAD")
	for _, tc := range []struct{ name, url, branch, detail string }{
		{"different repository", root, "main", "repo changed during attach"},
		{"missing remote", filepath.Join(root, "absent"), "main", "check project pipeline backend remote"},
		{"missing branch", remote, "other", "clone project pipeline backend remote"},
		{"valid branch", remote, "main", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			released := 0
			svc := service{dataSourcesService: &fakes.DataSourceService{ResolveGitAuthFn: func(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.GitDataSourceAuth, error) {
				return &datasourcessvc.GitDataSourceAuth{RepoURL: tc.url, Cleanup: func() { released++ }}, nil
			}}}
			backend := resolvedProjectPipelineBackend{repo: tc.url, trackedBranch: tc.branch, dataSourceSlug: "connection", provider: model.DataSourceTypeGit}
			if tc.name == "different repository" {
				backend.repo = remote
			}
			store, commit, cleanup, err := svc.openProjectBackendRepo(t.Context(), "acme", backend)
			if tc.detail != "" {
				require.ErrorContains(t, err, tc.detail)
				require.Nil(t, store)
				require.Nil(t, cleanup)
			} else {
				require.NoError(t, err)
				beforeCleanup := released
				cleanup()
				require.Zero(t, beforeCleanup)
				require.NotNil(t, commit)
				require.Equal(t, head, *commit)
			}
			require.Equal(t, 1, released)
		})
	}
}
