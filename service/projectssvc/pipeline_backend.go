package projectssvc

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"path"
	"regexp"
	"strconv"
	"strings"
	"time"

	gitconnector "github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	"github.com/Braidplane/braidplane-core/pkg/ptr"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/validate"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/projects"
	"github.com/Braidplane/braidplane-core/postgres/repositorysetups"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
)

var (
	commitLikeBranchPattern = regexp.MustCompile(`^[0-9a-f]{7,40}$`)
	githubOwnerPattern      = regexp.MustCompile(`^[A-Za-z0-9](?:[A-Za-z0-9-]{0,37}[A-Za-z0-9])?$`)
	githubRepositoryPattern = regexp.MustCompile(`^[A-Za-z0-9_.-]+$`)
)

type resolvedProjectPipelineBackend struct {
	requireUnconfigured      bool
	expectedProjectUpdatedAt *time.Time
	dataSourceSlug           slug.Slug
	provider                 model.DataSourceType
	repo                     string
	trackedBranch            string
	pipelineDir              string
	firstCommitSHA           *string
	createdRepoURL           string
	proposalAuthority        *datasourcessvc.GitHubProposalAuthority
	delegatedSource          *datasourcessvc.DelegatedGitProjectSource
	verifyTemplateSource     func(context.Context) error
}

func (s *service) SetProjectPipelineBackend(
	ctx context.Context,
	orgSlug, projectSlug slug.Slug,
	params model.SetProjectPipelineBackend,
) (*model.Project, error) {
	if err := validate.Default().Struct(params); err != nil {
		return nil, xerror.ValidationFailed().With(err)
	}

	trackedBranch, err := validateTrackedBranch(params.TrackedBranch)
	if err != nil {
		return nil, err
	}
	pipelineDir, err := validatePipelineDir(params.PipelineDir)
	if err != nil {
		return nil, err
	}

	delegated := authorization.DelegatedSource(ctx) != ""
	if delegated && (params.Mode != model.SetProjectPipelineBackendModeAdoptExisting || params.ExpectedRepository == "") {
		return nil, authorization.ErrQueuedDelegationDenied
	}
	if params.TemplateReviewDigest != "" {
		if delegated {
			return nil, authorization.ErrQueuedDelegationDenied
		}
		return s.applyReviewedPipelineBackendTemplate(ctx, orgSlug, projectSlug, params)
	}
	if expected := params.ExpectedProjectUpdatedAt; expected != nil {
		if params.Mode != model.SetProjectPipelineBackendModeAdoptExisting {
			return nil, xerror.ValidationFailed().Detail("expected_project_updated_at requires adopt_existing")
		}
		project, err := s.GetProject(ctx, orgSlug, projectSlug)
		if err != nil {
			return nil, err
		}
		if !project.UpdatedAt.Equal(*expected) {
			return nil, ErrPipelineBackendProjectChanged
		}
	}
	backend, err := s.resolvePipelineBackend(ctx, orgSlug, params.DataSourceSlug, trackedBranch, pipelineDir)
	if err != nil {
		return nil, err
	}

	backend.expectedProjectUpdatedAt = params.ExpectedProjectUpdatedAt
	if delegated {
		if backend.repo != params.ExpectedRepository {
			return nil, ErrPipelineBackendDataSourceChanged.Detail("the expected repository does not match the saved Git source")
		}
		backend.requireUnconfigured = params.ExpectedProjectUpdatedAt == nil
		return s.adoptDelegatedPipelineBackend(ctx, orgSlug, projectSlug, backend)
	}
	if params.ExpectedRepository != "" && !sameSetupRepository(backend.repo, params.ExpectedRepository) {
		return nil, xerror.AlreadyExists(xerror.Project).Detail("repository source changed during project setup")
	}
	backend.requireUnconfigured = params.RequireUnconfigured
	switch params.Mode {
	case model.SetProjectPipelineBackendModeAdoptExisting:
		if backend.provider == model.DataSourceTypeGithub {
			if s.repositoryManager == nil {
				return nil, xerror.ExecutionUnavailable().Detail("repository validation is unavailable")
			}
			if err := s.repositoryManager.ValidateRepository(ctx, orgSlug, backend.dataSourceSlug, backend.trackedBranch); err != nil {
				return nil, xerror.Wrapf("validate project pipeline repository permissions: %w", err)
			}
		}
		return s.adoptProjectPipelineBackend(ctx, orgSlug, projectSlug, backend)
	case model.SetProjectPipelineBackendModeCreateFromTemplate:
		return s.createProjectPipelineBackend(ctx, orgSlug, projectSlug, params, backend)
	default:
		return nil, xerror.ValidationFailed().Detail("pipeline backend mode is required")
	}
}

func (s *service) adoptProjectPipelineBackend(
	ctx context.Context,
	orgSlug, projectSlug slug.Slug,
	backend resolvedProjectPipelineBackend,
) (*model.Project, error) {
	repoStore, lastAppliedCommit, cleanup, err := s.openProjectBackendRepo(ctx, orgSlug, backend)
	if err != nil {
		return nil, err
	}
	defer cleanup()
	return s.applyAdoptedProjectPipelineBackend(ctx, orgSlug, projectSlug, backend, repoStore, lastAppliedCommit)
}

type delegatedBackendSourcePreparer interface {
	PrepareDelegatedProjectSource(context.Context, slug.Slug, datasourcessvc.DelegatedGitProjectSource) (
		context.Context, datasourcessvc.GitExecutionAuth, *datasourcessvc.DelegatedGitProjectSource, error,
	)
}

func (d ServiceWithLogging) SupportsDelegatedBackendAdoption() bool {
	service, ok := d._base.(interface{ SupportsDelegatedBackendAdoption() bool })
	return ok && service.SupportsDelegatedBackendAdoption()
}

func (s *service) SupportsDelegatedBackendAdoption() bool {
	_, canPrepare := s.dataSourcesService.(delegatedBackendSourcePreparer)
	executor, canExecute := s.remoteGitExecutor.(interface{ SupportsDelegatedProjectSource() bool })
	return canPrepare && canExecute && executor.SupportsDelegatedProjectSource() && s.remoteGitMaxBytes > 0
}

func (s *service) adoptDelegatedPipelineBackend(ctx context.Context, org, project slug.Slug, backend resolvedProjectPipelineBackend) (*model.Project, error) {
	if !s.SupportsDelegatedBackendAdoption() {
		return nil, authorization.ErrQueuedDelegationDenied
	}
	preparer := s.dataSourcesService.(delegatedBackendSourcePreparer)
	ctx, auth, source, err := preparer.PrepareDelegatedProjectSource(ctx, org, datasourcessvc.DelegatedGitProjectSource{
		Project: project, Source: backend.dataSourceSlug, Repository: backend.repo, Branch: backend.trackedBranch,
		PipelineDir: backend.pipelineDir, ExpectedProjectUpdatedAt: backend.expectedProjectUpdatedAt,
		Git: datasourcessvc.DelegatedGitBranchBinding{Operation: datasourcessvc.AdoptPipelineBackendOperation},
	})
	if err != nil {
		return nil, err
	}
	defer clear(auth.CredentialsJSON)
	if source == nil || !providercall.HasCheck(ctx) {
		return nil, authorization.ErrQueuedDelegationDenied
	}
	if backend.provider == model.DataSourceTypeGithub {
		if auth.GitHubProposalAuthority == nil || auth.GitHubProposalAuthority.Authority.ValidateForPersistence() != nil {
			return nil, pipelinesvc.ErrPipelineProposalAuthorityDenied
		}
		backend.proposalAuthority = auth.GitHubProposalAuthority
		auth.GitHubProposalAuthority = nil
	}
	snapshot, err := s.remoteGitExecutor.ExecuteGitSourceSnapshot(ctx, pipelinegit.RemoteSourceRequest{
		OrganizationSlug: org, DataSourceSlug: backend.dataSourceSlug, Branch: backend.trackedBranch, Delegated: source,
		Auth: auth, MaxBytes: s.remoteGitMaxBytes, MaxFiles: pipelinegit.MaxRemoteSourceSnapshotFiles,
	})
	if err != nil {
		return nil, err
	}
	if snapshot == nil || ptr.Value(snapshot.SourceRepo) != backend.repo ||
		ptr.Value(snapshot.SourceRef) != ptr.Value(branchRefPtr(backend.trackedBranch)) {
		return nil, authorization.ErrQueuedAuthorityLost
	}
	if err := providercall.Check(ctx); err != nil {
		return nil, err
	}
	backend.delegatedSource = source
	repoStore := pipelinegit.NewSnapshotRepoStore(snapshot.Files)
	return s.applyAdoptedProjectPipelineBackend(ctx, org, project, backend, repoStore, snapshot.LastAppliedCommit)
}

func (s *service) applyAdoptedProjectPipelineBackend(
	ctx context.Context,
	orgSlug, projectSlug slug.Slug,
	backend resolvedProjectPipelineBackend,
	repoStore repostore.RepoStore,
	lastAppliedCommit *string,
) (*model.Project, error) {
	if lastAppliedCommit == nil || strings.TrimSpace(ptr.Value(lastAppliedCommit)) == "" {
		return nil, ErrPipelineBackendReconcileFailed.Detail("repository branch has no commit to register")
	}
	if backend.firstCommitSHA != nil &&
		!strings.EqualFold(strings.TrimSpace(ptr.Value(backend.firstCommitSHA)), strings.TrimSpace(ptr.Value(lastAppliedCommit))) {
		return nil, ErrPipelineBackendReconcileFailed.Detail("repository changed before its first commit could be validated")
	}
	backend.firstCommitSHA = lastAppliedCommit

	return s.reconcileAdoptedProjectPipelineBackend(ctx, orgSlug, projectSlug, backend, repoStore, lastAppliedCommit)
}

func templateRepositoryTarget(owner, name string) (string, string, error) {
	owner, name = strings.TrimSpace(owner), strings.TrimSpace(name)
	if owner == "" || name == "" {
		return "", "", xerror.ValidationFailed().Detail("provider_owner and repository_name are required")
	}
	if !githubOwnerPattern.MatchString(owner) || !githubRepositoryPattern.MatchString(name) || name == "." || name == ".." {
		return "", "", xerror.ValidationFailed().Detail("provider_owner or repository_name is not a valid GitHub repository target")
	}
	return owner, name, nil
}

func (s *service) createProjectPipelineBackend(
	ctx context.Context,
	orgSlug, projectSlug slug.Slug,
	params model.SetProjectPipelineBackend,
	backend resolvedProjectPipelineBackend,
) (*model.Project, error) {
	if s.repositoryManager == nil {
		return nil, xerror.ExecutionUnavailable().Detail("repository bootstrap is unavailable")
	}
	if backend.provider != model.DataSourceTypeGithub {
		return nil, pipelinegit.ErrRepositoryBootstrapUnsupported
	}
	if backend.proposalAuthority != nil {
		return nil, pipelinegit.ErrRepositoryBootstrapUnsupported.Detail("managed GitHub sources are bound to one selected repository; use adopt_existing")
	}
	owner, name, err := templateRepositoryTarget(params.ProviderOwner, params.RepositoryName)
	if err != nil {
		return nil, err
	}
	backend.repo = repostore.NormalizeRemoteURL("https://github.com/" + owner + "/" + name + ".git")
	current, err := s.GetProject(ctx, orgSlug, projectSlug)
	if err != nil {
		return nil, err
	}
	if backend.expectedProjectUpdatedAt != nil && !current.UpdatedAt.Equal(*backend.expectedProjectUpdatedAt) {
		return nil, ErrPipelineBackendProjectChanged
	}
	if current.PipelineBackend != nil && current.PipelineBackend.DataSourceSlug == backend.dataSourceSlug &&
		strings.EqualFold(current.PipelineBackend.Repo, backend.repo) &&
		current.PipelineBackend.TrackedBranch == backend.trackedBranch &&
		current.PipelineBackend.PipelineDir == backend.pipelineDir {
		return current, nil
	}
	created, err := s.repositoryManager.BootstrapRepository(ctx, pipelinegit.RepositoryBootstrapOperation{
		OrganizationSlug: orgSlug,
		DataSourceSlug:   backend.dataSourceSlug,
		Owner:            owner,
		Name:             name,
		DefaultBranch:    backend.trackedBranch,
		PipelineDir:      backend.pipelineDir,
	})
	if err != nil {
		return nil, xerror.Wrapf("bootstrap project pipeline repository: %w", err)
	}
	bootstrapOp := pipelinegit.RepositoryBootstrapOperation{
		OrganizationSlug: orgSlug,
		DataSourceSlug:   backend.dataSourceSlug,
		Owner:            owner,
		Name:             name,
	}
	var repositoryID int64
	if created != nil {
		bootstrapOp.RepositoryID = created.RepositoryID
		repositoryID, _ = strconv.ParseInt(created.RepositoryID, 10, 64)
	}
	cleanupBootstrap := func(cause error) error {
		if repositoryID <= 0 {
			return xerror.Join(cause, gitprovider.ErrRepositoryCleanupFailed.Detail("provider returned no valid created repository ID; automatic cleanup was not attempted"))
		}
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		if cleanupErr := s.repositoryManager.DeleteRepository(cleanupCtx, bootstrapOp); cleanupErr != nil {
			return xerror.Join(cause, gitprovider.ErrRepositoryCleanupFailed.With(cleanupErr))
		}
		return cause
	}
	if created == nil || repositoryID <= 0 || !strings.EqualFold(repostore.NormalizeRemoteURL(created.RemoteURL), backend.repo) ||
		created.FirstCommitSHA != strings.TrimSpace(created.FirstCommitSHA) || created.FirstCommitSHA == "" {
		return nil, cleanupBootstrap(xerror.Unexpected().Detail("provider returned inconsistent repository provenance"))
	}
	backend.repo = repostore.NormalizeRemoteURL(created.RemoteURL)
	backend.firstCommitSHA = &created.FirstCommitSHA
	backend.createdRepoURL = created.RemoteURL
	project, err := s.adoptProjectPipelineBackend(ctx, orgSlug, projectSlug, backend)
	if err == nil {
		return project, nil
	}
	if xerror.Is(err, errPipelineBackendCommitUnknown) {
		return nil, err
	}
	return nil, cleanupBootstrap(err)
}

func (s *service) reconcileAdoptedProjectPipelineBackend(
	ctx context.Context,
	orgSlug, projectSlug slug.Slug,
	backend resolvedProjectPipelineBackend,
	repoStore repostore.RepoStore,
	lastAppliedCommit *string,
) (*model.Project, error) {
	// Keep the backend, authority, imported specs, and response read in one transaction.
	var project *model.Project
	err := s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		if backend.delegatedSource != nil {
			if err := backend.delegatedSource.VerifyTransaction(ctx, tx); err != nil {
				return err
			}
			if backend.provider == model.DataSourceTypeGitlab {
				if err := markAdoptedGitLabSetupAttached(ctx, tx, orgSlug, projectSlug, backend); err != nil {
					return err
				}
			}
		}
		if err := s.persistProjectPipelineBackendIdentity(ctx, orgSlug, projectSlug, backend); err != nil {
			return err
		}
		result, err := s.pipelineStore.ReconcileFromGit(ctx, orgSlug, projectSlug, repoStore, pipelinesvc.ReconcileFromGitParams{
			PipelineDir: backend.pipelineDir, SourceRef: branchRefPtr(backend.trackedBranch), LastAppliedCommit: lastAppliedCommit,
		})
		if err != nil {
			return err
		}
		if err := projectPipelineBackendReconcileFailure(result); err != nil {
			return err
		}
		saved, err := s.projectsRepo.FindBySlug(ctx, tx, orgSlug, projectSlug)
		if err != nil {
			return xerror.Wrapf("read attached project pipeline backend: %w", err)
		}
		project = toProject(saved)
		return nil
	})
	if err != nil && project != nil {
		// Once the callback succeeds, a failed commit response may leave the project attached.
		return nil, errPipelineBackendCommitUnknown.With(err)
	}
	return project, err
}

func markAdoptedGitLabSetupAttached(ctx context.Context, tx postgres.DBTX, org, project slug.Slug, backend resolvedProjectPipelineBackend) error {
	repo := repositorysetups.New()
	row, err := repo.GetAttempt(ctx, tx, org, project, backend.dataSourceSlug)
	if xerror.Is(err, repositorysetups.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if row.Status != model.ProjectRepositorySetupStatusSourceCreated.String() || row.AbandonedAt != nil {
		return nil
	}
	setup, err := setupFromRow(project, row)
	if err != nil {
		return err
	}
	if setup.Request.Provider != model.DataSourceTypeGitlab || setup.Request.TrackedBranch != backend.trackedBranch ||
		setup.Request.PipelineDir != backend.pipelineDir {
		return nil
	}
	var saved gitconnector.ProviderConfig
	if err := json.Unmarshal(backend.delegatedSource.Git.Config, &saved); err != nil {
		return ErrPipelineBackendDataSourceChanged.Detail("the admitted GitLab source has invalid repository metadata")
	}
	if setup.RepositoryID == "" || setup.RepositoryID != saved.Repository.ID || setup.FirstCommitSHA == "" ||
		!strings.EqualFold(saved.Repository.FullName, setup.Request.Owner+"/"+setup.Request.RepositoryName) ||
		(setup.RepositoryURL != saved.Repository.WebURL && setup.RepositoryURL != saved.Repository.WebURL+".git") {
		return nil
	}
	if setup.RepositoryInstance != "" && setupRepositoryURL(&gitprovider.RepositoryBootstrapResult{
		RemoteURL: setup.RepositoryURL, VerifiedInstance: setup.RepositoryInstance,
	}, setup.Request) == "" {
		return nil
	}

	lease, err := slug.WithRandomSuffix("lease", 18)
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	claimed, err := repo.Claim(ctx, tx, org, project, setup.Slug, lease.String())
	if err != nil {
		return err
	}
	if claimed.Status != row.Status || !bytes.Equal(claimed.Request, row.Request) || !bytes.Equal(claimed.Result, row.Result) {
		return repositorysetups.ErrLeaseLost
	}
	claimed.Status, claimed.FailureCode = model.ProjectRepositorySetupStatusAttached.String(), ""
	if err := repo.Update(ctx, tx, org, project, lease.String(), claimed); err != nil {
		return err
	}
	return repo.Release(ctx, tx, org, project, lease.String())
}

func projectPipelineBackendReconcileFailure(result *pipelinesvc.ReconcileFromGitResult) error {
	if result == nil || result.Failed == 0 {
		return nil
	}

	detail := fmt.Sprintf(
		"project pipeline backend reconcile failed with %d file failure(s)",
		result.Failed,
	)
	if len(result.Failures) > 0 {
		failure := result.Failures[0]
		detail = fmt.Sprintf(
			"%s; first failure path=%q stage=%q: %s",
			detail,
			failure.PipelinePath,
			failure.Stage,
			failure.Message,
		)
	}

	return ErrPipelineBackendReconcileFailed.Detail(detail)
}

func (s *service) enqueueProjectRemoteCleanup(
	ctx context.Context,
	tx postgres.DBTX,
	orgSlug, projectSlug slug.Slug,
) error {
	project, err := s.projectsRepo.FindBySlugForUpdate(ctx, tx, orgSlug, projectSlug)
	if err != nil {
		return xerror.Wrapf("lock project backend for remote cleanup: %w", err)
	}
	if project.PipelineBackendDataSourceSlug == nil || project.PipelineBackendTrackedBranch == nil {
		return nil
	}
	if s.pipelineGitProducer == nil {
		return xerror.ExecutionUnavailable().Detail("pipeline git producer is required for remote cleanup")
	}

	specs, err := s.pipelineStore.List(ctx, orgSlug, projectSlug, model.ListRequest{})
	if err != nil {
		return xerror.Wrapf("list project pipelines for remote cleanup: %w", err)
	}

	branch := strings.TrimSpace(*project.PipelineBackendTrackedBranch)
	for _, spec := range specs {
		if spec.SourcePath == nil {
			continue
		}

		path := strings.TrimSpace(*spec.SourcePath)
		if path == "" {
			continue
		}

		if _, err := s.pipelineGitProducer.EnqueueDeleteFile(
			ctx,
			tx,
			orgSlug,
			*project.PipelineBackendDataSourceSlug,
			spec.Slug,
			&branch,
			path,
			"delete pipeline "+spec.Slug.String(),
		); err != nil {
			return xerror.Wrapf("enqueue project pipeline remote cleanup %s: %w", spec.Slug, err)
		}
	}

	return nil
}

func (s *service) persistProjectPipelineBackendIdentity(
	ctx context.Context,
	orgSlug, projectSlug slug.Slug,
	backend resolvedProjectPipelineBackend,
) error {
	return s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		if backend.requireUnconfigured || backend.expectedProjectUpdatedAt != nil {
			current, err := s.projectsRepo.FindBySlugForUpdate(ctx, tx, orgSlug, projectSlug)
			if err != nil {
				return err
			}
			if backend.expectedProjectUpdatedAt != nil && !current.UpdatedAt.Equal(*backend.expectedProjectUpdatedAt) {
				return ErrPipelineBackendProjectChanged
			}
			if backend.requireUnconfigured && current.PipelineBackendDataSourceSlug != nil {
				return xerror.AlreadyExists(xerror.Project).Detail("project pipeline backend was configured during repository setup")
			}
		}
		if err := s.projectsRepo.SetPipelineBackend(ctx, tx, &projects.SetPipelineBackendParams{
			OrgSlug:                       orgSlug,
			Slug:                          projectSlug,
			PipelineBackendDataSourceSlug: backend.dataSourceSlug,
			PipelineBackendRepo:           backend.repo,
			PipelineBackendTrackedBranch:  backend.trackedBranch,
			PipelineBackendPipelineDir:    backend.pipelineDir,
			PipelineBackendFirstCommitSHA: backend.firstCommitSHA,
		}); err != nil {
			switch {
			case xerror.Is(err, projects.ErrPipelineBackendDataSourceUnavailable):
				return ErrPipelineBackendDataSourceUnavailable
			case xerror.Is(err, projects.ErrPipelineBackendTaken):
				return ErrPipelineBackendTaken.WithPublicDetail("This repository and tracked branch are already connected to another project. Choose another repository or branch; changing the pipeline path does not create a separate backend.")
			default:
				return xerror.Wrapf("set project pipeline backend: %w", err)
			}
		}

		if backend.verifyTemplateSource != nil {
			if err := backend.verifyTemplateSource(ctx); err != nil {
				return err
			}
		}

		var authority model.PipelineProposalAuthority
		var credentialSlug slug.Slug
		if backend.proposalAuthority != nil {
			authority = backend.proposalAuthority.Authority
			credentialSlug = backend.proposalAuthority.CredentialSlug
		}
		binding := projects.BindProposalAuthorityParams{
			OrgSlug: orgSlug, ProjectSlug: projectSlug,
			DataSourceSlug: backend.dataSourceSlug, CredentialSlug: credentialSlug, Authority: authority,
		}
		if err := s.projectsRepo.RevokeChangedProposalAuthority(ctx, tx, binding); err != nil {
			return err
		}
		switch {
		case backend.proposalAuthority != nil:
			return s.projectsRepo.BindGitHubProposalAuthority(ctx, tx, binding)
		case backend.provider == model.DataSourceTypeGit:
			return s.projectsRepo.BindGitBranchProposalAuthority(ctx, tx, binding)
		case backend.provider == model.DataSourceTypeGitlab:
			return s.projectsRepo.BindGitLabProposalAuthority(ctx, tx, binding)
		default:
			return nil
		}
	})
}

func (s *service) resolvePipelineBackend(
	ctx context.Context,
	orgSlug, dataSourceSlug slug.Slug,
	trackedBranch, pipelineDir string,
) (resolvedProjectPipelineBackend, error) {
	ds, err := s.dataSourcesService.FindBySlug(ctx, orgSlug, dataSourceSlug)
	if err != nil {
		return resolvedProjectPipelineBackend{}, xerror.Wrapf(
			"find project pipeline backend data source: %w",
			err,
		)
	}
	if ds == nil || !ds.IsActive {
		return resolvedProjectPipelineBackend{}, ErrPipelineBackendDataSourceUnavailable
	}
	if ds.ReadOnly {
		return resolvedProjectPipelineBackend{}, ErrPipelineBackendReadOnly.Detail(
			"project pipeline backend data source must be write-capable",
		)
	}
	if ds.Type != model.DataSourceTypeGit &&
		ds.Type != model.DataSourceTypeGithub &&
		ds.Type != model.DataSourceTypeGitlab {
		return resolvedProjectPipelineBackend{}, ErrPipelineBackendDataSourceTypeNotAllowed.Detail(
			"project pipeline backend data source must be git, github, or gitlab",
		)
	}

	var cfg gitconnector.Config
	var providerConfig gitconnector.ProviderConfig
	if err := json.Unmarshal(ds.Config, &cfg); err != nil {
		return resolvedProjectPipelineBackend{}, xerror.Wrapf(
			"decode project pipeline backend config: %w",
			err,
		)
	}
	if ds.Type != model.DataSourceTypeGit {
		if err := json.Unmarshal(ds.Config, &providerConfig); err != nil {
			return resolvedProjectPipelineBackend{}, xerror.Wrapf("decode managed pipeline backend config: %w", err)
		}
		cfg.RepoURL = providerConfig.Repository.WebURL
	}
	if strings.TrimSpace(cfg.RepoURL) == "" {
		return resolvedProjectPipelineBackend{}, ErrPipelineBackendDataSourceUnavailable.Detail("pipeline backend repository is required")
	}

	var proposalAuthority *datasourcessvc.GitHubProposalAuthority
	if ds.Type == model.DataSourceTypeGithub && authorization.DelegatedSource(ctx) == "" {
		if providerConfig.Repository.ID != "" {
			auth, err := s.dataSourcesService.ResolveGitExecutionAuth(ctx, orgSlug, dataSourceSlug)
			if err != nil {
				return resolvedProjectPipelineBackend{}, err
			}
			if auth == nil || auth.GitHubProposalAuthority == nil {
				return resolvedProjectPipelineBackend{}, pipelinesvc.ErrPipelineProposalAuthorityDenied
			}
			proposalAuthority = auth.GitHubProposalAuthority
			if err := proposalAuthority.Authority.ValidateForPersistence(); err != nil {
				return resolvedProjectPipelineBackend{}, err
			}
		}
	}
	return resolvedProjectPipelineBackend{
		proposalAuthority: proposalAuthority,
		dataSourceSlug:    dataSourceSlug,
		provider:          ds.Type,
		repo:              repostore.NormalizeRemoteURL(cfg.RepoURL),
		trackedBranch:     trackedBranch,
		pipelineDir:       pipelineDir,
	}, nil
}

func (s *service) openProjectBackendRepo(
	ctx context.Context,
	orgSlug slug.Slug,
	backend resolvedProjectPipelineBackend,
) (
	repostore.RepoStore,
	*string,
	func(),
	error,
) {
	if s.remoteGitExecutor != nil {
		return s.openRemoteProjectBackendRepo(ctx, orgSlug, backend)
	}
	auth, err := s.dataSourcesService.ResolveGitAuth(ctx, orgSlug, backend.dataSourceSlug)
	if err != nil {
		return nil, nil, nil, xerror.Wrapf("resolve project pipeline backend auth: %w", err)
	}
	if err := validateProjectBackendAuthRepo(backend, auth); err != nil {
		if auth.Cleanup != nil {
			auth.Cleanup()
		}
		return nil, nil, nil, err
	}
	if backend.createdRepoURL != "" {
		auth.RepoURL = backend.createdRepoURL
	}

	remoteGit := repostore.NewRemoteGit()
	if err := remoteGit.CheckRemote(ctx, auth.RepoURL, auth.Env); err != nil {
		if auth.Cleanup != nil {
			auth.Cleanup()
		}
		return nil, nil, nil, xerror.Wrapf("check project pipeline backend remote: %w", err)
	}

	repoStore, repoRoot, cloneCleanup, err := remoteGit.CloneRemote(
		ctx,
		auth.RepoURL,
		backend.trackedBranch,
		auth.Env,
	)
	if err != nil {
		if auth.Cleanup != nil {
			auth.Cleanup()
		}
		return nil, nil, nil, xerror.Wrapf("clone project pipeline backend remote: %w", err)
	}
	metadata := repostore.ResolveGitMetadata(ctx, repoRoot)
	return repoStore, metadata.LastCommit, combineCleanup(auth.Cleanup, cloneCleanup), nil
}

func (s *service) openRemoteProjectBackendRepo(
	ctx context.Context,
	orgSlug slug.Slug,
	backend resolvedProjectPipelineBackend,
) (repostore.RepoStore, *string, func(), error) {
	if s.remoteGitMaxBytes <= 0 {
		return nil, nil, nil, xerror.ExecutionUnavailable().Detail(
			"project pipeline backend snapshot byte limit is required",
		)
	}
	auth, err := s.dataSourcesService.ResolveGitExecutionAuth(ctx, orgSlug, backend.dataSourceSlug)
	if err != nil {
		return nil, nil, nil, xerror.Wrapf("resolve project pipeline backend execution auth: %w", err)
	}
	if auth == nil {
		return nil, nil, nil, ErrPipelineBackendDataSourceUnavailable
	}
	var cfg gitconnector.Config
	if err := json.Unmarshal(auth.ConfigJSON, &cfg); err != nil {
		return nil, nil, nil, xerror.InvalidInput(xerror.DataSource).Detail("Git connection config is invalid")
	}
	if err := validateProjectBackendAuthRepo(backend, &datasourcessvc.GitDataSourceAuth{RepoURL: cfg.RepoURL}); err != nil {
		return nil, nil, nil, err
	}
	if backend.createdRepoURL != "" {
		auth.ConfigJSON, err = gitExecutionConfigForRepository(auth.ConfigJSON, backend.createdRepoURL)
		if err != nil {
			return nil, nil, nil, err
		}
	}
	snapshot, err := s.remoteGitExecutor.ExecuteGitSourceSnapshot(ctx, pipelinegit.RemoteSourceRequest{
		OrganizationSlug: orgSlug,
		DataSourceSlug:   backend.dataSourceSlug,
		Auth:             *auth,
		Reviewed:         pipelinegit.ReviewedBackendExecutionFromContext(ctx),
		Branch:           backend.trackedBranch,
		MaxBytes:         s.remoteGitMaxBytes,
		MaxFiles:         pipelinegit.MaxRemoteSourceSnapshotFiles,
	})
	if err != nil {
		return nil, nil, nil, xerror.Wrapf("snapshot project pipeline backend remote: %w", err)
	}
	if snapshot == nil || snapshot.SourceRepo == nil ||
		!backend.matchesRepository(*snapshot.SourceRepo) {
		return nil, nil, nil, ErrPipelineBackendDataSourceChanged.Detail(
			"project pipeline backend snapshot source does not match the selected data source",
		)
	}
	return pipelinegit.NewSnapshotRepoStore(snapshot.Files), snapshot.LastAppliedCommit, func() {}, nil
}

func (backend resolvedProjectPipelineBackend) matchesRepository(remote string) bool {
	actual := repostore.NormalizeRemoteURL(remote)
	if backend.provider == model.DataSourceTypeGitlab && strings.Contains(backend.repo, "://") && strings.HasSuffix(actual, ".git") {
		return strings.TrimSuffix(actual, ".git") == backend.repo
	}
	return actual == backend.repo
}

func validateProjectBackendAuthRepo(
	backend resolvedProjectPipelineBackend,
	auth *datasourcessvc.GitDataSourceAuth,
) error {
	if auth == nil {
		return ErrPipelineBackendDataSourceUnavailable.Detail(
			"project pipeline backend data source auth is required",
		)
	}

	if backend.matchesRepository(auth.RepoURL) || backend.createdRepoURL != "" {
		return nil
	}

	return ErrPipelineBackendDataSourceChanged.Detailf(
		"project pipeline backend data source repo changed during attach: expected %q, got %q",
		backend.repo,
		repostore.NormalizeRemoteURL(auth.RepoURL),
	)
}

func gitExecutionConfigForRepository(configJSON []byte, repo string) ([]byte, error) {
	var config map[string]any
	if err := json.Unmarshal(configJSON, &config); err != nil {
		return nil, xerror.InvalidInput(xerror.DataSource).Detail("GitHub connection config is invalid")
	}
	config["repo_url"] = repo
	encoded, err := json.Marshal(config)
	if err != nil {
		return nil, xerror.Wrapf("encode GitHub repository execution config: %w", err)
	}
	return encoded, nil
}

func validateTrackedBranch(value string) (string, error) {
	branch := strings.TrimSpace(value)
	if branch == "" {
		return "", ErrPipelineBackendTrackedBranchInvalid.Detail("tracked_branch is required")
	}
	if strings.HasPrefix(branch, "refs/") {
		return "", ErrPipelineBackendTrackedBranchInvalid.Detail(
			"tracked_branch must be a branch name, not a full ref",
		)
	}
	if commitLikeBranchPattern.MatchString(branch) {
		return "", ErrPipelineBackendTrackedBranchInvalid.Detail(
			"tracked_branch must be a branch name, not a commit SHA",
		)
	}
	if len(branch) > 255 || branch == "@" || strings.HasPrefix(branch, "-") || strings.HasSuffix(branch, ".") || strings.Contains(branch, "..") || strings.Contains(branch, "@{") || strings.ContainsAny(branch, "~^:?*[\\") || strings.IndexFunc(branch, func(r rune) bool { return r <= 32 || r == 127 }) >= 0 {
		return "", ErrPipelineBackendTrackedBranchInvalid.Detail("tracked_branch must be a valid Git branch name")
	}
	for _, part := range strings.Split(branch, "/") {
		if part == "" || strings.HasPrefix(part, ".") || strings.HasSuffix(part, ".lock") {
			return "", ErrPipelineBackendTrackedBranchInvalid.Detail("tracked_branch must be a valid Git branch name")
		}
	}
	return branch, nil
}

func validatePipelineDir(value string) (string, error) {
	dir := strings.TrimSpace(strings.ReplaceAll(value, "\\", "/"))
	cleaned := path.Clean(dir)
	if dir == "" || cleaned == "." || strings.HasPrefix(cleaned, "/") ||
		cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return "", xerror.InvalidInput(xerror.Project).Detail(
			"pipeline_dir must be a repository-relative directory",
		)
	}
	if len(cleaned) > 1024 || strings.IndexFunc(cleaned, func(r rune) bool { return r < 32 || r == 127 }) >= 0 {
		return "", xerror.InvalidInput(xerror.Project).Detail("pipeline_dir must be a valid repository-relative directory")
	}
	for _, part := range strings.Split(cleaned, "/") {
		if strings.EqualFold(part, ".git") {
			return "", xerror.InvalidInput(xerror.Project).Detail("pipeline_dir cannot use the Git metadata directory")
		}
	}
	return cleaned, nil
}

func branchRefPtr(branch string) *string {
	if strings.TrimSpace(branch) == "" {
		return nil
	}
	ref := "refs/heads/" + strings.TrimSpace(branch)
	return &ref
}

func combineCleanup(cleanups ...func()) func() {
	return func() {
		for i := len(cleanups) - 1; i >= 0; i-- {
			if cleanups[i] != nil {
				cleanups[i]()
			}
		}
	}
}
