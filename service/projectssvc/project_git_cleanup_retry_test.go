package projectssvc

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/queue"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
	"github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/postgres/projects"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	workerproducer "github.com/Braidplane/braidplane-core/service/worker/producer"
)

type retryCleanupQueue struct {
	workerproducer.PipelineGitProducer
	paths []string
	err   error
}

func (q *retryCleanupQueue) EnqueueDeleteFile(_ context.Context, _ postgres.DBTX, org, source, pipeline slug.Slug, branch *string, path, _ string) (queue.QueuedJob, error) {
	q.paths = append(q.paths, strings.Join([]string{org.String(), source.String(), pipeline.String(), *branch, path}, ":"))
	return queue.QueuedJob{}, q.err
}

func (q *retryCleanupQueue) EnqueueProjectGitCleanup(context.Context, postgres.DBTX, jobs.ProjectGitCleanupArgs) (queue.QueuedJob, error) {
	q.paths = append(q.paths, "delegated")
	return queue.QueuedJob{}, q.err
}

type retryCleanupStore struct{ projectPipelineStore }

func (retryCleanupStore) List(context.Context, slug.Slug, slug.Slug, model.ListRequest) ([]*pipelines.PipelineSpec, error) {
	return []*pipelines.PipelineSpec{{Slug: "local"}, {Slug: "orders", SourcePath: new("pipelines/orders.yml")}}, nil
}

func TestCleanupRetryQueueFailurePreventsDeletion(t *testing.T) {
	project := &projects.Project{Slug: "project", PipelineBackendDataSourceSlug: new(slug.Slug("source")), PipelineBackendTrackedBranch: new("main")}
	deletes := 0
	repo := &fakeProjectsRepo{
		findBySlugFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*projects.Project, error) {
			if project == nil {
				return nil, projects.ErrNotFound
			}
			return project, nil
		},
		deleteFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) error { deletes++; project = nil; return nil },
	}
	events := &recoveryEvents{}
	q := &retryCleanupQueue{err: xerror.New(xerror.KindUnavailable, "FIXTURE_UNAVAILABLE", "queue unavailable")}
	svc := &service{txm: fakeSetupTXM{}, projectsRepo: repo, eventProducer: events, pipelineGitProducer: q, pipelineStore: retryCleanupStore{}}
	remove := func() error {
		return svc.DeleteProject(t.Context(), "acme", "project", model.DeleteProjectOptions{CleanupRemote: true}, model.UserEventActor("operator"))
	}
	require.ErrorIs(t, remove(), q.err)
	require.Zero(t, deletes)
	require.Empty(t, events.actions)
	require.NotNil(t, project)
	q.err = nil
	require.NoError(t, remove())
	require.ErrorIs(t, remove(), projects.ErrNotFound)
	require.Equal(t, 1, deletes)
	require.Equal(t, []model.EventAction{model.EventActionDelete}, events.actions)
	const target = "acme:source:orders:main:pipelines/orders.yml"
	require.Equal(t, []string{target, target}, q.paths)
}

type retryCleanupExecutor struct {
	pipelinegit.RemoteSourceExecutor
	calls int
}

func (*retryCleanupExecutor) SupportsDelegatedProjectGitCleanup() bool { return true }
func (*retryCleanupExecutor) SupportsDelegatedProjectGitCleanupSource(kind model.DataSourceType, managed bool) bool {
	return kind == model.DataSourceTypeGit && !managed
}

func (r *retryCleanupExecutor) ExecuteDelegatedProjectGitCleanup(context.Context, authorization.DeletedProjectCleanupClaim, model.ProjectGitCleanupArgs) error {
	r.calls++
	return nil
}

func TestCleanupRetryDelegatedAdmission(t *testing.T) {
	fault := xerror.New(xerror.KindUnavailable, "FIXTURE_UNAVAILABLE", "lock failed")
	for _, tc := range []struct {
		name string
		want error
	}{
		{"unscoped", authorization.ErrQueuedDelegationDenied}, {"lock", fault}, {"no backend", nil}, {"branch", ErrPipelineBackendTrackedBranchInvalid}, {"directory", xerror.InvalidInput(xerror.Project)}, {"list", xerror.Unexpected()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scope := authorization.DelegationScopeKey(authorization.SourceDelegatedUser, authorization.OperationCleanupDeletedProjectRemoteFiles)
			if tc.name == "unscoped" {
				scope = ""
			}
			ctx := authorization.WithDelegatedPrincipal(t.Context(), authorization.DelegatedPrincipal{Organization: "acme", User: "operator"}, []string{scope}, func(context.Context, postgres.DBTX) error { return nil })
			q := &retryCleanupQueue{}
			repo := &fakeProjectsRepo{findBySlugFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug) (*projects.Project, error) {
				p := &projects.Project{PipelineBackendTrackedBranch: new("main"), PipelineBackendPipelineDir: new("pipelines")}
				switch tc.name {
				case "lock":
					return nil, fault
				case "no backend":
					return &projects.Project{}, nil
				case "branch":
					p.PipelineBackendTrackedBranch = new("refs/heads/main")
				case "directory":
					p.PipelineBackendPipelineDir = new("../private")
				}
				return p, nil
			}}
			svc := &service{projectsRepo: repo, remoteGitExecutor: &retryCleanupExecutor{}, pipelineGitProducer: q}
			err := svc.enqueueDelegatedProjectGitCleanup(ctx, retryCleanupDB{err: fault}, "acme", "project")
			require.ErrorIs(t, err, tc.want)
			require.Empty(t, q.paths)
		})
	}
}

func TestCleanupRetryRejectsAmbiguousOwnership(t *testing.T) {
	first := dbgen.ListOwnedProjectGitCleanupFilesRow{Slug: "orders", SourcePath: "pipelines/orders.yml", SourceRef: "refs/heads/main", LastAppliedCommit: strings.Repeat("AB", 20)}
	second := dbgen.ListOwnedProjectGitCleanupFilesRow{Slug: "stock", SourcePath: "pipelines/stock.yml", SourceRef: "main", LastAppliedCommit: strings.Repeat("CD", 32)}
	for _, scenario := range []string{"valid", "control", "ref", "commit", "duplicate"} {
		t.Run(scenario, func(t *testing.T) {
			row := second
			switch scenario {
			case "control":
				row.SourcePath = "pipelines/stock\nyml"
			case "ref":
				row.SourceRef = "refs/tags/main"
			case "commit":
				row.LastAppliedCommit = "abcd"
			case "duplicate":
				row.SourcePath = first.SourcePath
			}
			files, err := ownedProjectGitCleanupFiles([]dbgen.ListOwnedProjectGitCleanupFilesRow{first, row}, "pipelines", "main")
			if scenario != "valid" {
				require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
				require.Nil(t, files)
				return
			}
			require.NoError(t, err)
			require.Equal(t, []model.ProjectGitCleanupFile{{PipelineSlug: first.Slug, Path: first.SourcePath, Commit: strings.ToLower(first.LastAppliedCommit)}, {PipelineSlug: second.Slug, Path: second.SourcePath, Commit: strings.ToLower(second.LastAppliedCommit)}}, files)
		})
	}
}

func TestCleanupRetryRejectsBrokenRemoteConfig(t *testing.T) {
	for _, binding := range []model.GitProviderBinding{{GitHubInstallationID: 7}, {GitLabAccountID: "account"}, {}} {
		remote, err := projectGitCleanupRepository([]byte("{"), binding)
		require.Error(t, err)
		require.Empty(t, remote)
		if binding.GitHubInstallationID > 0 || binding.GitLabAccountID != "" {
			require.ErrorIs(t, err, authorization.ErrQueuedAuthorityLost)
		}
	}
}

type retryCleanupDB struct {
	postgres.DBTX
	err     error
	row     pgx.Row
	advance func() error
}

func (d retryCleanupDB) Query(context.Context, string, ...any) (pgx.Rows, error) { return nil, d.err }
func (d retryCleanupDB) QueryRow(context.Context, string, ...any) pgx.Row        { return d.row }

func (d retryCleanupDB) Exec(context.Context, string, ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, d.advance()
}

type retryCleanupRow func(...any) error

func (r retryCleanupRow) Scan(dest ...any) error { return r(dest...) }

func TestCleanupRetryRejectsIncompleteJobBeforeDispatch(t *testing.T) {
	remote := &retryCleanupExecutor{}
	_, err := NewProjectGitCleanupRunner(fakeSetupTXM{}, nil)
	require.ErrorIs(t, err, xerror.ExecutionUnavailable())
	tx := &repositoryAdmissionTransactions{}
	runner, err := NewProjectGitCleanupRunner(tx, remote)
	require.NoError(t, err)
	for _, missing := range []string{"delegation", "source", "credential", "repository", "files", "supported provider"} {
		args := jobs.ProjectGitCleanupArgs{Delegated: true, Provider: model.GitProviderBinding{Provider: "git"}, SourceID: 1, CredentialID: 2, Repository: "https://git.example.test/orders", Files: []model.ProjectGitCleanupFile{{Path: "pipelines/orders.yml"}}}
		switch missing {
		case "delegation":
			args.Delegated = false
		case "source":
			args.SourceID = 0
		case "credential":
			args.CredentialID = 0
		case "repository":
			args.Repository = ""
		case "files":
			args.Files = nil
		case "supported provider":
			args.Provider.Provider = "unknown"
		}
		require.ErrorIs(t, runner.Execute(t.Context(), authorization.DeletedProjectCleanupClaim{}, args), authorization.ErrQueuedDelegationDenied, missing)
		require.Zero(t, tx.writes, missing)
		require.Zero(t, tx.reads, missing)
	}
	require.Zero(t, remote.calls)
}

func TestCleanupRetryLateRenewalRequiresLiveReservation(t *testing.T) {
	previous := time.Unix(100, 0)
	renewed := previous.Add(time.Hour)
	fault := xerror.New(xerror.KindUnavailable, "FIXTURE_UNAVAILABLE", "database unavailable")
	for _, scenario := range []string{"expired", "read failure", "stale", "source missing", "source failure", "repository changed", "advance failure"} {
		t.Run(scenario, func(t *testing.T) {
			reads := 0
			config := []byte(`{"repository":{"id":"42","name":"orders","full_name":"acme/orders","web_url":"https://gitlab.example.test/acme/orders"}}`)
			advances := 0
			db := retryCleanupDB{advance: func() error { advances++; return fault }, row: retryCleanupRow(func(dest ...any) error {
				reads++
				if reads == 1 {
					switch scenario {
					case "expired":
						return pgx.ErrNoRows
					case "read failure":
						return fault
					}
					*dest[0].(*pgtype.Timestamptz) = pgtype.Timestamptz{Time: previous, Valid: true}
					*dest[1].(*pgtype.Int8) = pgtype.Int8{Int64: 3, Valid: scenario != "stale"}
					return nil
				}
				switch scenario {
				case "source missing":
					return pgx.ErrNoRows
				case "source failure":
					return fault
				}
				*dest[0].(*string) = "gitlab"
				*dest[7].(*string) = "42"
				*dest[8].(*string) = "33"
				*dest[1].(*[]byte) = config
				*dest[2].(*int64) = 4
				*dest[3].(*slug.Slug) = "grant"
				*dest[4].(*pgtype.Timestamptz) = pgtype.Timestamptz{Time: renewed, Valid: true}
				return nil
			})}
			args := jobs.ProjectGitCleanupArgs{Provider: model.GitProviderBinding{Provider: "gitlab", GitLabAccountID: "33", ProviderRepositoryID: "42", CredentialVersion: "grant/old", ConfigDigest: model.GitConfigurationHash(config)}, Repository: "https://gitlab.example.test/acme/orders.git"}
			if scenario == "repository changed" {
				args.Repository = "https://gitlab.example.test/acme/other.git"
			}
			err := recordProjectGitLabCleanupRenewal(t.Context(), db, args, dbgen.FindProjectGitCleanupCredentialReservationParams{JobID: 7, Attempt: 1}, previous, renewed)
			if scenario == "advance failure" {
				require.Equal(t, 1, advances)
			} else {
				require.Zero(t, advances)
			}
			if scenario == "read failure" || scenario == "source failure" || scenario == "advance failure" {
				require.ErrorIs(t, err, fault)
			} else {
				require.NoError(t, err)
			}
			if scenario == "expired" || scenario == "read failure" || scenario == "stale" {
				require.Equal(t, 1, reads)
			} else {
				require.Equal(t, 2, reads)
			}
		})
	}
}
