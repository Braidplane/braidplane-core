package executionbroker

import (
	"context"
	"encoding/json"
	"time"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/executiondelivery"
	"github.com/Braidplane/braidplane-core/pkg/ptr"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	requestrepo "github.com/Braidplane/braidplane-core/postgres/executionrequests"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
)

const (
	kindDelegatedProjectGitCleanup     = "delegated_project_git_cleanup"
	errorCodeProjectGitCleanupConflict = "project_git_cleanup_conflict"
)

// ProjectGitCleanupExecutor resolves the saved Git credential and submits the isolated write.
type ProjectGitCleanupExecutor struct {
	*Broker
	resolver      pipelinegit.GitExecutionAuthResolver
	managedGitHub bool
}

func (b *Broker) ProjectGitCleanupExecutor(resolver pipelinegit.GitExecutionAuthResolver, managedGitHub bool) *ProjectGitCleanupExecutor {
	return &ProjectGitCleanupExecutor{Broker: b, resolver: resolver, managedGitHub: managedGitHub}
}

func (e *ProjectGitCleanupExecutor) SupportsDelegatedProjectGitCleanup() bool {
	return e != nil && e.Broker != nil && e.resolver != nil
}

func (e *ProjectGitCleanupExecutor) SupportsDelegatedProjectGitCleanupSource(kind model.DataSourceType, managedGitHub bool) bool {
	switch kind {
	case model.DataSourceTypeGit, model.DataSourceTypeGithub, model.DataSourceTypeGitlab:
		return e.SupportsDelegatedProjectGitCleanup() &&
			(!managedGitHub || (kind == model.DataSourceTypeGithub && e.managedGitHub)) &&
			e.registry.Availability(kind, connector.StoredMethod(kind, "")).Code == connector.Available
	default:
		return false
	}
}

func (e *ProjectGitCleanupExecutor) ExecuteDelegatedProjectGitCleanup(ctx context.Context, claim authorization.DeletedProjectCleanupClaim, args model.ProjectGitCleanupArgs) error {
	kind := args.GitSourceType()
	if !e.SupportsDelegatedProjectGitCleanupSource(kind, args.Provider.GitHubInstallationID > 0) || !providercall.HasCheck(ctx) || !args.Delegated ||
		args.Provider.CredentialVersion == "" {
		return authorization.ErrQueuedDelegationDenied
	}
	ctx = reqctx.WithAuditActor(ctx, args.Actor)
	if args.Actor.Type == model.EventActorTypeUser {
		ctx = executiondelivery.WithInitiatingUser(ctx, ptr.Value(args.Actor.Slug))
	}
	if err := providercall.Check(ctx); err != nil {
		return err
	}
	ctx = datasourcessvc.WithProjectGitCleanupCredential(ctx, args.Provider)
	ctx = datasourcessvc.WithGitExecutionCredentialCheck(ctx, args.Provider.CredentialVersion, func(ctx context.Context, version string) error {
		if version != args.Provider.CredentialVersion {
			return authorization.ErrQueuedAuthorityLost
		}
		return providercall.Check(ctx)
	})
	auth, err := e.resolver.ResolveGitExecutionAuth(ctx, args.OrganizationSlug, args.DataSourceSlug)
	if err != nil {
		return err
	}
	if auth == nil {
		return authorization.ErrQueuedAuthorityLost
	}
	defer clear(auth.CredentialsJSON)
	if auth.DataSourceType != kind {
		return authorization.ErrQueuedAuthorityLost
	}
	_, err = e.submitAndWait(ctx, args.OrganizationSlug.String(), kindDelegatedProjectGitCleanup, pipelinegit.RemoteProjectGitCleanupRequest{
		Claim: claim, Args: args, Auth: *auth,
	})
	return err
}

func projectGitCleanupClaim(request pipelinegit.RemoteProjectGitCleanupRequest) (requestrepo.ProjectGitCleanupClaim, error) {
	args, err := json.Marshal(request.Args)
	if err != nil {
		return requestrepo.ProjectGitCleanupClaim{}, xerror.Unexpected().With(err)
	}
	return requestrepo.ProjectGitCleanupClaim{
		JobID: request.Claim.JobID, Attempt: request.Claim.Attempt, AttemptedAt: request.Claim.AttemptedAt, Args: args,
	}, nil
}

func (b *Broker) bindDelegatedProjectGitCleanup(ctx context.Context, tx postgres.DBTX, id uuid.UUID, request pipelinegit.RemoteProjectGitCleanupRequest) error {
	args, auth := request.Args, request.Auth
	updatedAt, err := time.Parse(time.RFC3339Nano, auth.GitCredentialRevision)
	if err != nil || auth.GitCredentialSlug == "" || auth.DataSourceType != args.GitSourceType() || !auth.GitWritable ||
		auth.GitDataSourceSlug != args.DataSourceSlug.String() || auth.CredentialReference != args.Provider.CredentialVersion ||
		credentialssvc.RuntimeCredentialVersion(slug.Slug(auth.GitCredentialSlug), updatedAt) != args.Provider.CredentialVersion ||
		auth.GitConfigurationHash != args.Provider.ConfigDigest || model.GitConfigurationHash(auth.ConfigJSON) != args.Provider.ConfigDigest {
		return authorization.ErrQueuedAuthorityLost
	}
	claim, err := projectGitCleanupClaim(request)
	if err != nil {
		return err
	}
	bound, err := requestrepo.New().BindDelegatedProjectGitCleanup(ctx, tx, id, claim, auth.GitCredentialSlug, updatedAt, auth.GitHubCleanupExpiresAt)
	if err != nil {
		return err
	}
	if !bound {
		return authorization.ErrQueuedAuthorityLost
	}
	return nil
}

func (b *Broker) checkDelegatedProjectGitCleanup(ctx context.Context, id, lease uuid.UUID, claim requestrepo.ProjectGitCleanupClaim) error {
	const operation = authorization.OperationCleanupDeletedProjectRemoteFiles
	facts, err := postgres.InRead(postgres.WithoutTransaction(ctx), b.txm, func(ctx context.Context, db postgres.DBTX) (requestrepo.ProjectGitCleanupAuthorization, error) {
		return requestrepo.New().ClaimedProjectGitCleanupAuthorization(ctx, db, id, lease, claim,
			authorization.DelegationScopeKey(authorization.SourceDelegatedUser, operation),
			authorization.DelegationScopeKey(authorization.SourceDelegatedMachine, operation))
	})
	if err != nil {
		return err
	}
	projectAllowed, err := authorization.CanWithResolvedFacts(ctx, model.Delete, model.ResourceProjects, facts.Project)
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
