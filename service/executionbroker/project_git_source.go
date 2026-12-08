package executionbroker

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/ptr"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/postgres"
	requestrepo "github.com/Braidplane/braidplane-core/postgres/executionrequests"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
)

func (b *Broker) SupportsDelegatedProjectSource() bool { return b != nil }

func bindDelegatedProjectGitSource(ctx context.Context, tx postgres.DBTX, id uuid.UUID, request pipelinegit.RemoteSourceRequest) error {
	source := request.Delegated
	if source == nil || source.Source != request.DataSourceSlug || source.Branch != request.Branch ||
		source.Git.Source != source.Source {
		return authorization.ErrQueuedDelegationDenied
	}
	if _, _, allowed := source.ProjectPermission(); !allowed {
		return authorization.ErrQueuedDelegationDenied
	}
	project := source.ProjectGrant
	dataSource := source.Git.Authorization
	projectTarget := project.TargetID
	project.TargetID = dataSource.TargetID
	if projectTarget == "" || dataSource.TargetID == "" || project != dataSource {
		return authorization.ErrQueuedAuthorityLost
	}
	git, err := guardedGitReadTarget(id, request.Auth, &source.Git)
	if err != nil {
		return err
	}
	bound, err := requestrepo.New().BindDelegatedProjectGitSource(ctx, tx, requestrepo.ProjectGitSourceTarget{
		GitBranchTarget: git, Project: source.Project, ProjectTarget: projectTarget,
		Repository: source.Repository, Branch: source.Branch, PipelineDir: source.PipelineDir,
		ExpectedProjectUpdatedAt: ptr.Value(source.ExpectedProjectUpdatedAt),
	})
	if err != nil {
		return err
	}
	if !bound {
		return authorization.ErrQueuedAuthorityLost
	}
	return nil
}

func (b *Broker) checkDelegatedProjectGitSource(ctx context.Context, id, claim uuid.UUID, binding *datasourcessvc.DelegatedGitProjectSource) error {
	action, resource, allowed := binding.ProjectPermission()
	if !allowed {
		return authorization.ErrQueuedDelegationDenied
	}
	operation := binding.Git.GitOperation()
	projectPermission := resource.String() + ":" + action.String()
	facts, err := postgres.InRead(postgres.WithoutTransaction(ctx), b.txm, func(ctx context.Context, db postgres.DBTX) (requestrepo.ProjectGitSourceAuthorization, error) {
		return requestrepo.New().ClaimedProjectGitSourceAuthorization(ctx, db, id, claim,
			authorization.DelegationScopeKey(authorization.SourceDelegatedUser, operation),
			authorization.DelegationScopeKey(authorization.SourceDelegatedMachine, operation), binding.PipelineDir, projectPermission)
	})
	if err != nil {
		return err
	}
	if facts.Replacement != (binding.ExpectedProjectUpdatedAt != nil) {
		return authorization.ErrQueuedAuthorityLost
	}
	if facts.Replacement {
		allowed, err := authorization.CanWithResolvedFacts(ctx, model.Update, model.ResourcePipelines, facts.Project)
		if err != nil {
			return err
		}
		if !allowed {
			return authorization.ErrQueuedAuthorityLost
		}
	}
	projectAllowed, err := authorization.CanWithResolvedFacts(ctx, action, resource, facts.Project)
	if err != nil {
		return err
	}
	sourceAllowed, err := authorization.CanWithResolvedFacts(ctx, model.Read, model.ResourceDataSources, facts.Source)
	if err != nil {
		return err
	}
	if !projectAllowed || !sourceAllowed {
		return authorization.ErrQueuedAuthorityLost
	}
	return nil
}
