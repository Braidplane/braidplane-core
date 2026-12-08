package executionbroker

import (
	"context"
	"strings"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/postgres"
	requestrepo "github.com/Braidplane/braidplane-core/postgres/executionrequests"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

func (b *Broker) SupportsDelegatedGitBranchListing() bool { return b != nil }

func guardedGitReadTarget(id uuid.UUID, auth datasourcessvc.GitExecutionAuth, binding *datasourcessvc.DelegatedGitBranchBinding) (requestrepo.GitBranchTarget, error) {
	credential, revision, ok := strings.Cut(auth.CredentialReference, "/")
	at, err := time.Parse(time.RFC3339Nano, revision)
	if !ok || credential == "" || err != nil || binding == nil {
		return requestrepo.GitBranchTarget{}, authorization.ErrQueuedAuthorityLost
	}
	target := requestrepo.GitBranchTarget{
		RequestID: id, Operation: binding.GitOperation(), Source: binding.Source, SourceType: auth.DataSourceType,
		Config: binding.Config, ConnectionRevision: binding.Revision,
		Credential: credential, CredentialUpdatedAt: at, Authority: binding.Authorization,
	}
	if access := auth.GitHubFileRead; access != nil {
		target.GitHubBinding, target.GitHubTokenExpiresAt = access.Binding, access.Token.ExpiresAt
	}
	if access := auth.GitLabFileRead; access != nil {
		target.GitLabAccountID = access.AccountID
	}
	return target, nil
}

func bindDelegatedGitBranch(ctx context.Context, tx postgres.DBTX, id uuid.UUID, request datasourcessvc.GitBranchRequest) error {
	target, err := guardedGitReadTarget(id, request.Auth, request.Delegated)
	if err != nil {
		return err
	}
	bound, err := requestrepo.New().BindDelegatedGitBranch(ctx, tx, target)
	if err != nil {
		return err
	}
	if !bound {
		return authorization.ErrQueuedAuthorityLost
	}
	return nil
}

func (b *Broker) checkDelegatedGitBranch(ctx context.Context, id, claim uuid.UUID, operation string) error {
	action := model.Read
	switch operation {
	case datasourcessvc.ListDataSourceBranchesOperation:
	case datasourcessvc.SelectProviderRepositoryOperation, datasourcessvc.AttachGitLabConnectionOperation:
		action = model.Update
	default:
		return authorization.ErrQueuedDelegationDenied
	}
	facts, err := postgres.InRead(postgres.WithoutTransaction(ctx), b.txm, func(ctx context.Context, db postgres.DBTX) (model.AuthorizationFacts, error) {
		return requestrepo.New().ClaimedGitBranchAuthorization(ctx, db, id, claim,
			authorization.DelegationScopeKey(authorization.SourceDelegatedUser, operation),
			authorization.DelegationScopeKey(authorization.SourceDelegatedMachine, operation), operation)
	})
	if err != nil {
		return err
	}
	allowed, err := authorization.CanWithResolvedFacts(ctx, action, model.ResourceDataSources, facts)
	if err != nil {
		return err
	}
	if !allowed {
		return authorization.ErrQueuedAuthorityLost
	}
	if operation == datasourcessvc.SelectProviderRepositoryOperation {
		allowed, err = authorization.CanWithResolvedFacts(ctx, model.Read, model.ResourceDataSources, facts)
		if err != nil {
			return err
		}
		if !allowed {
			return authorization.ErrQueuedAuthorityLost
		}
	}
	return nil
}
