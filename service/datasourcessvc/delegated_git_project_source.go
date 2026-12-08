package datasourcessvc

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	"github.com/Braidplane/braidplane-core/connector"
	gitconnector "github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/ptr"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/postgres/githubapps"
	"github.com/Braidplane/braidplane-core/postgres/mcpauth"
	"github.com/Braidplane/braidplane-core/postgres/projects"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
)

const (
	ImportODCSArtifactsOperation  = "importODCSArtifacts"
	ReconcilePipelinesOperation   = "reconcilePipelines"
	AdoptPipelineBackendOperation = "setProjectPipelineBackend"
)

// DelegatedGitProjectSource pins the saved project backend and its Git connection.
type DelegatedGitProjectSource struct {
	Project                  slug.Slug                   `json:"project"`
	Source                   slug.Slug                   `json:"source"`
	Repository               string                      `json:"repository"`
	Branch                   string                      `json:"branch"`
	PipelineDir              string                      `json:"pipeline_dir,omitempty"`
	ExpectedProjectUpdatedAt *time.Time                  `json:"expected_project_updated_at,omitempty"`
	ProjectGrant             mcpauth.QueuedAuthorization `json:"project_grant"`
	Git                      DelegatedGitBranchBinding   `json:"git"`

	verifyTransaction func(context.Context, postgres.DBTX) error
}

func (s *DelegatedGitProjectSource) ProjectPermission() (model.Action, model.Resource, bool) {
	switch s.Git.GitOperation() {
	case ImportODCSArtifactsOperation:
		return model.Create, model.ResourceProjects, s.PipelineDir == "" && s.ExpectedProjectUpdatedAt == nil
	case ReconcilePipelinesOperation:
		return model.Update, model.ResourcePipelines, s.PipelineDir != "" && s.ExpectedProjectUpdatedAt == nil
	case AdoptPipelineBackendOperation:
		return model.Update, model.ResourceProjects, s.PipelineDir != ""
	default:
		return 0, 0, false
	}
}

func (s *DelegatedGitProjectSource) VerifyTransaction(ctx context.Context, tx postgres.DBTX) error {
	if s == nil || s.verifyTransaction == nil {
		return authorization.ErrQueuedDelegationDenied
	}
	return s.verifyTransaction(ctx, tx)
}

type delegatedProjectSourceService interface {
	PrepareDelegatedProjectSource(context.Context, slug.Slug, DelegatedGitProjectSource) (
		context.Context, GitExecutionAuth, *DelegatedGitProjectSource, error,
	)
}

func (d ServiceWithLogging) PrepareDelegatedProjectSource(ctx context.Context, org slug.Slug, source DelegatedGitProjectSource) (
	context.Context, GitExecutionAuth, *DelegatedGitProjectSource, error,
) {
	service, ok := d._base.(delegatedProjectSourceService)
	if !ok {
		return ctx, GitExecutionAuth{}, nil, authorization.ErrQueuedDelegationDenied
	}
	return service.PrepareDelegatedProjectSource(ctx, org, source)
}

func (s *service) PrepareDelegatedProjectSource(ctx context.Context, org slug.Slug, request DelegatedGitProjectSource) (
	context.Context, GitExecutionAuth, *DelegatedGitProjectSource, error,
) {
	var empty GitExecutionAuth
	projectAction, projectResource, allowed := request.ProjectPermission()
	if !allowed || request.Project == "" || request.Source == "" || request.Repository == "" || request.Branch == "" ||
		authorization.DelegatedSource(ctx) == "" {
		return ctx, empty, nil, authorization.ErrQueuedDelegationDenied
	}
	source, err := s.findRepoDataSource(ctx, org, request.Source)
	if err != nil {
		return ctx, empty, nil, err
	}
	operation := request.Git.GitOperation()
	adopting := operation == AdoptPipelineBackendOperation
	if !source.IsActive || source.Credential == nil {
		return ctx, empty, nil, authorization.ErrQueuedAuthorityLost
	}
	if adopting && !supportsDelegatedBackendSource(source) {
		return ctx, empty, nil, authorization.ErrQueuedDelegationDenied
	}
	var repoURL, providerWebURL string
	if managed, ok := managedProviderGitConfig(source); ok {
		repoURL = managed.Repository.WebURL + ".git"
		if source.Type == model.DataSourceTypeGitlab {
			providerWebURL = managed.Repository.WebURL
		}
	} else {
		var config gitconnector.Config
		if err := json.Unmarshal(source.Config, &config); err != nil {
			return ctx, empty, nil, authorization.ErrQueuedAuthorityLost
		}
		repoURL = config.RepoURL
	}
	if repostore.NormalizeRemoteURL(repoURL) != request.Repository && repostore.NormalizeRemoteURL(providerWebURL) != request.Repository {
		return ctx, empty, nil, authorization.ErrQueuedAuthorityLost
	}
	if err := s.connectorRegistry.Require(source.Type, storedConnectorMethod(source.Type, source.Credential)); err != nil {
		return ctx, empty, nil, err
	}
	actor := authorization.DelegatedActor(ctx)
	projectInput := authorization.QueuedActorInput(authorization.Input{
		Operation: operation, Action: projectAction, Resource: projectResource,
		OrgSlug: &org, Target: model.AuthorizationTarget{Kind: "projects", Slug: request.Project},
	}, actor)
	sourceInput := authorization.QueuedActorInput(authorization.Input{
		Operation: operation, Action: model.Read, Resource: model.ResourceDataSources,
		OrgSlug: &org, Target: model.AuthorizationTarget{Kind: "datasources", Slug: request.Source},
	}, actor)
	bound := &DelegatedGitProjectSource{
		Project: request.Project, Source: request.Source, Repository: request.Repository, Branch: request.Branch, PipelineDir: request.PipelineDir,
		ExpectedProjectUpdatedAt: request.ExpectedProjectUpdatedAt,
		Git: DelegatedGitBranchBinding{
			Operation: operation, Source: source.Slug, Config: source.Config, Revision: source.ConnectionTestRevision,
		},
	}
	projectRepo := projects.NewRepository()
	digest := model.GitConfigurationHash(source.Config)
	version := credentialssvc.RuntimeCredentialVersion(source.Credential.Slug, source.Credential.UpdatedAt)
	checkBinding := func(ctx context.Context, tx postgres.DBTX, expectedVersion string) error {
		projectGrant, err := authorization.DelegatedProviderBinding(ctx, tx, projectInput)
		if err != nil {
			return err
		}
		if request.ExpectedProjectUpdatedAt != nil {
			pipelineInput := projectInput
			pipelineInput.Resource = model.ResourcePipelines
			pipelineGrant, err := authorization.DelegatedProviderBinding(ctx, tx, pipelineInput)
			if err != nil {
				return err
			}
			if pipelineGrant != projectGrant {
				return authorization.ErrQueuedAuthorityLost
			}
		}
		sourceGrant, err := authorization.DelegatedProviderBinding(ctx, tx, sourceInput)
		if err != nil {
			return err
		}
		project, err := projectRepo.FindBySlug(ctx, tx, org, request.Project)
		if err != nil {
			return err
		}
		backendMatches := project.PipelineBackendDataSourceSlug == nil
		if adopting && request.ExpectedProjectUpdatedAt != nil {
			backendMatches = project.UpdatedAt.Equal(*request.ExpectedProjectUpdatedAt)
		}
		if !adopting {
			backendMatches = ptr.Value(project.PipelineBackendDataSourceSlug) == request.Source &&
				ptr.Value(project.PipelineBackendRepo) == request.Repository &&
				ptr.Value(project.PipelineBackendTrackedBranch) == request.Branch &&
				(request.PipelineDir == "" || ptr.Value(project.PipelineBackendPipelineDir) == request.PipelineDir)
		}
		if !backendMatches || (bound.ProjectGrant.TargetID != "" && bound.ProjectGrant != projectGrant) ||
			(bound.Git.Authorization.TargetID != "" && bound.Git.Authorization != sourceGrant) {
			return authorization.ErrQueuedAuthorityLost
		}
		current, err := s.repo.FindBySlug(ctx, tx, org, request.Source)
		if err != nil {
			return err
		}
		revision := bound.Git.Revision
		if expectedVersion != version {
			revision++
		}
		if !sameGitBranchSource(source, current, expectedVersion, digest) || current.ConnectionTestRevision != revision ||
			(adopting && !supportsDelegatedBackendSource(current)) {
			return authorization.ErrQueuedAuthorityLost
		}
		bound.ProjectGrant = projectGrant
		bound.Git.Authorization = sourceGrant
		bound.Git.Revision = current.ConnectionTestRevision
		version = expectedVersion
		return nil
	}
	check := func(ctx context.Context, expectedVersion string) error {
		return s.txm.RunRead(postgres.WithoutTransaction(ctx), func(ctx context.Context, tx postgres.DBTX) error {
			return checkBinding(ctx, tx, expectedVersion)
		})
	}
	callerCtx := ctx
	verify := func(ctx context.Context) error {
		if err := providercall.Check(callerCtx); err != nil {
			return err
		}
		return check(ctx, version)
	}
	ctx = providercall.WithCheck(callerCtx, verify)
	if err := verify(ctx); err != nil {
		return ctx, empty, nil, err
	}
	var auth *GitExecutionAuth
	switch {
	case gitBranchUsesSavedRemote(source.Type, source.Config):
		if source.Credential.Kind != credentialssvc.CredentialKindStaticSecret.String() {
			return ctx, empty, nil, connector.ErrConnectorUnavailable
		}
		payload, err := s.resolveBoundStaticGitBranchCredential(ctx, org, source, version)
		if err != nil {
			return ctx, empty, nil, err
		}
		auth = &GitExecutionAuth{DataSourceType: source.Type, CredentialsJSON: payload, CredentialReference: version}
	case source.Type == model.DataSourceTypeGithub:
		ctx = withGitHubFileRead(ctx, source.Config, version, verify, false, adopting)
		auth, err = s.ResolveGitExecutionAuth(ctx, org, source.Slug)
	case source.Type == model.DataSourceTypeGitlab:
		ctx = WithGitLabFileRead(ctx, source.Config, version, source.Credential.Account.ID, check)
		auth, err = s.ResolveGitExecutionAuth(ctx, org, source.Slug)
	default:
		return ctx, empty, nil, connector.ErrConnectorUnavailable
	}
	if err != nil {
		return ctx, empty, nil, err
	}
	if err := providercall.Check(ctx); err != nil {
		clear(auth.CredentialsJSON)
		return ctx, empty, nil, err
	}
	bound.verifyTransaction = func(ctx context.Context, tx postgres.DBTX) error {
		if _, err := projectRepo.FindBySlugForUpdate(ctx, tx, org, request.Project); err != nil {
			return err
		}
		if err := datasources.LockProjectGitDataSource(ctx, tx, org, request.Source); err != nil {
			return err
		}
		if err := mcpauth.LockTenantGrantUse(ctx, tx, bound.ProjectGrant); err != nil {
			return authorization.ErrQueuedAuthorityLost.With(err)
		}
		if err := checkBinding(ctx, tx, version); err != nil {
			return err
		}
		if access := auth.GitHubFileRead; access != nil {
			config, repositoryID, valid := savedGitHubFileRepository(source.Config)
			if !valid || !access.Token.ExpiresAt.After(time.Now()) {
				return authorization.ErrQueuedAuthorityLost
			}
			if err := githubapps.LockRepositoryBinding(ctx, tx, org, access.Binding, repositoryID, config.Repository.FullName); err != nil {
				return authorization.ErrQueuedAuthorityLost.With(err)
			}
		}
		return nil
	}
	return ctx, *auth, bound, nil
}

func supportsDelegatedBackendSource(source *datasources.DataSource) bool {
	if source.ReadOnly {
		return false
	}
	return source.Type == model.DataSourceTypeGit ||
		(source.Type == model.DataSourceTypeGithub && gitHubFileReadCredentialVersion(source) != "") ||
		(source.Type == model.DataSourceTypeGitlab && gitLabFileReadCredentialVersion(source) != "" &&
			slices.Contains(source.Credential.Scopes, "write_repository"))
}

// BindDelegatedProjectSourceRead installs the same guarded Git transport used by saved branch reads.
func BindDelegatedProjectSourceRead(ctx context.Context, auth GitExecutionAuth, binding *DelegatedGitProjectSource) (context.Context, GitExecutionAuth, error) {
	if binding == nil || binding.ProjectGrant.TargetID == "" || binding.Git.Authorization.TargetID == "" || !providercall.HasCheck(ctx) {
		return ctx, auth, authorization.ErrQueuedDelegationDenied
	}
	if _, _, allowed := binding.ProjectPermission(); !allowed {
		return ctx, auth, authorization.ErrQueuedDelegationDenied
	}
	return bindGitBranchRead(ctx, GitBranchRequest{Auth: auth, Delegated: &binding.Git})
}
