package projectssvc

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"io/fs"
	"strings"

	"github.com/jackc/pgx/v5"

	gitconnector "github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/ptr"
	"github.com/Braidplane/braidplane-core/pkg/queue"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

var ErrDelegatedProjectGitCleanupUnavailable = xerror.New(
	xerror.KindUnavailable, "PROJECT_REMOTE_CLEANUP_UNAVAILABLE", "Delegated project Git cleanup is unavailable",
)

type delegatedProjectGitCleanupQueue interface {
	EnqueueProjectGitCleanup(context.Context, postgres.DBTX, jobs.ProjectGitCleanupArgs) (queue.QueuedJob, error)
}

func (s *service) enqueueDelegatedProjectGitCleanup(ctx context.Context, tx postgres.DBTX, org, project slug.Slug) error {
	const operation = authorization.OperationCleanupDeletedProjectRemoteFiles
	if !authorization.DelegatedOperationInScope(ctx, operation) {
		return authorization.ErrQueuedDelegationDenied
	}
	executor, enabled := s.remoteGitExecutor.(RemoteProjectGitCleanupExecutor)
	producer, available := s.pipelineGitProducer.(delegatedProjectGitCleanupQueue)
	if !enabled || !executor.SupportsDelegatedProjectGitCleanup() || !available {
		return ErrDelegatedProjectGitCleanupUnavailable
	}
	saved, err := s.projectsRepo.FindBySlugForUpdate(ctx, tx, org, project)
	if err != nil {
		return err
	}
	if saved.PipelineBackendDataSourceSlug == nil && saved.PipelineBackendRepo == nil && saved.PipelineBackendTrackedBranch == nil {
		return nil
	}
	branch, err := validateTrackedBranch(ptr.Value(saved.PipelineBackendTrackedBranch))
	if err != nil {
		return err
	}
	dir, err := validatePipelineDir(ptr.Value(saved.PipelineBackendPipelineDir))
	if err != nil {
		return err
	}
	queries := dbgen.New(tx)
	rows, err := queries.ListOwnedProjectGitCleanupFiles(ctx, dbgen.ListOwnedProjectGitCleanupFilesParams{OrgSlug: org, ProjectSlug: project})
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	files, err := ownedProjectGitCleanupFiles(rows, dir, branch)
	if err != nil || len(files) == 0 {
		return err
	}
	source, err := queries.LockProjectGitCleanupSource(ctx, dbgen.LockProjectGitCleanupSourceParams{OrgSlug: org, ProjectSlug: project})
	if xerror.Is(err, pgx.ErrNoRows) {
		return ErrDelegatedProjectGitCleanupUnavailable.WithPublicDetail("The saved writable static Git source is unavailable for delegated cleanup")
	}
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	kind, err := model.DataSourceTypeString(source.SourceType)
	if err != nil || !executor.SupportsDelegatedProjectGitCleanupSource(kind) {
		return ErrDelegatedProjectGitCleanupUnavailable
	}
	var config gitconnector.Config
	if err := json.Unmarshal(source.Config, &config); err != nil {
		return xerror.Unexpected().With(err)
	}
	repository := repostore.NormalizeRemoteURL(config.RepoURL)
	if repository == "" || repostore.NormalizeRemoteURL(ptr.Value(saved.PipelineBackendRepo)) != repository || ptr.Value(saved.PipelineBackendDataSourceSlug) != source.SourceSlug {
		return ErrPipelineBackendDataSourceChanged
	}
	actor := authorization.DelegatedActor(ctx)
	args := jobs.ProjectGitCleanupArgs{
		OrganizationSlug: org, ProjectSlug: project, DataSourceSlug: source.SourceSlug,
		SourceID: source.SourceID, CredentialID: source.CredentialID, ConnectionRevision: source.ConnectionTestRevision,
		Provider: model.GitProviderBinding{
			Provider: kind.String(), ConfigDigest: model.GitConfigurationHash(source.Config),
			CredentialVersion: credentialssvc.RuntimeCredentialVersion(source.CredentialSlug, source.CredentialUpdatedAt.Time),
		},
		Repository: repository, Branch: branch, PipelineDir: dir, Files: files, Actor: actor, Delegated: true,
	}
	queued, err := producer.EnqueueProjectGitCleanup(ctx, tx, args)
	if err != nil {
		return err
	}
	return authorization.SaveQueuedDelegation(ctx, tx, queued.ID, projectGitCleanupAuthorization(args), model.ProjectGitCleanupArgs(args), authorization.Input{
		Action: model.Read, Resource: model.ResourceDataSources,
		Target: model.AuthorizationTarget{Kind: "datasources", Slug: source.SourceSlug},
	})
}

func ownedProjectGitCleanupFiles(rows []dbgen.ListOwnedProjectGitCleanupFilesRow, dir, branch string) ([]model.ProjectGitCleanupFile, error) {
	files := make([]model.ProjectGitCleanupFile, 0, len(rows))
	paths := make(map[string]struct{}, len(rows))
	for _, row := range rows {
		file, ref, commit := row.SourcePath, row.SourceRef, row.LastAppliedCommit
		if !strings.HasPrefix(file, dir+"/") || !fs.ValidPath(file) || strings.Contains(file, "\\") ||
			strings.IndexFunc(file, func(r rune) bool { return r < 32 || r == 127 }) >= 0 || repostore.ValidateRepositoryPath(file) != nil {
			return nil, authorization.ErrQueuedDelegationDenied
		}
		if ref != "refs/heads/"+branch && ref != branch {
			return nil, authorization.ErrQueuedDelegationDenied
		}
		if _, err := hex.DecodeString(commit); err != nil || (len(commit) != 40 && len(commit) != 64) {
			return nil, authorization.ErrQueuedDelegationDenied
		}
		if _, duplicate := paths[file]; duplicate {
			return nil, authorization.ErrQueuedDelegationDenied
		}
		paths[file] = struct{}{}
		files = append(files, model.ProjectGitCleanupFile{PipelineSlug: row.Slug, Path: file, Commit: strings.ToLower(commit)})
	}
	return files, nil
}
