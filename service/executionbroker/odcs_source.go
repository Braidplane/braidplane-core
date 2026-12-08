package executionbroker

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/postgres"
	requestrepo "github.com/Braidplane/braidplane-core/postgres/executionrequests"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
)

func (b *Broker) SupportsDelegatedProjectSource() bool { return b != nil }

func bindDelegatedODCSSource(ctx context.Context, tx postgres.DBTX, id uuid.UUID, request pipelinegit.RemoteSourceRequest) error {
	source := request.Delegated
	if source == nil || source.Source != request.DataSourceSlug || source.Branch != request.Branch ||
		source.Git.Source != source.Source || source.Git.GitOperation() != datasourcessvc.ImportODCSArtifactsOperation {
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
	bound, err := requestrepo.New().BindDelegatedODCSSource(ctx, tx, requestrepo.ODCSSourceTarget{
		GitBranchTarget: git, Project: source.Project, ProjectTarget: projectTarget,
		Repository: source.Repository, Branch: source.Branch,
	})
	if err != nil {
		return err
	}
	if !bound {
		return authorization.ErrQueuedAuthorityLost
	}
	return nil
}

func (b *Broker) checkDelegatedODCSSource(ctx context.Context, id, claim uuid.UUID) error {
	const operation = datasourcessvc.ImportODCSArtifactsOperation
	facts, err := postgres.InRead(postgres.WithoutTransaction(ctx), b.txm, func(ctx context.Context, db postgres.DBTX) (requestrepo.ODCSSourceAuthorization, error) {
		return requestrepo.New().ClaimedODCSSourceAuthorization(ctx, db, id, claim,
			authorization.DelegationScopeKey(authorization.SourceDelegatedUser, operation),
			authorization.DelegationScopeKey(authorization.SourceDelegatedMachine, operation))
	})
	if err != nil {
		return err
	}
	projectAllowed, err := authorization.CanWithResolvedFacts(ctx, model.Create, model.ResourceProjects, facts.Project)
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
