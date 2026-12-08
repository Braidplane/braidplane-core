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

func bindDelegatedGitBranch(ctx context.Context, tx postgres.DBTX, id uuid.UUID, request datasourcessvc.GitBranchRequest) error {
	credential, revision, ok := strings.Cut(request.Auth.CredentialReference, "/")
	at, err := time.Parse(time.RFC3339Nano, revision)
	if !ok || credential == "" || err != nil || request.Delegated == nil {
		return authorization.ErrQueuedAuthorityLost
	}
	target := requestrepo.GitBranchTarget{
		RequestID: id, Operation: request.Delegated.GitOperation(), Source: request.Delegated.Source, SourceType: request.Auth.DataSourceType,
		Config: request.Delegated.Config, ConnectionRevision: request.Delegated.Revision,
		Credential: credential, CredentialUpdatedAt: at, Authority: request.Delegated.Authorization,
	}
	if access := request.Auth.GitHubFileRead; access != nil {
		target.GitHubBinding, target.GitHubTokenExpiresAt = access.Binding, access.Token.ExpiresAt
	}
	if access := request.Auth.GitLabFileRead; access != nil {
		target.GitLabAccountID = access.AccountID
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
