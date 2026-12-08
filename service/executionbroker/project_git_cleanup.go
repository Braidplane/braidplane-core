package executionbroker

import (
	"context"
	"encoding/json"
	"strings"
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
	kindDelegatedProjectGitLabCleanup  = "delegated_project_gitlab_cleanup"
	errorCodeProjectGitCleanupConflict = "project_git_cleanup_conflict"
)

type gitLabProjectCleanupDispatcher interface {
	DispatchGitLabProjectCleanup(context.Context, postgres.DBTX, uuid.UUID) error
}

func isDelegatedProjectGitCleanup(kind string) bool {
	return kind == kindDelegatedProjectGitCleanup || kind == kindDelegatedProjectGitLabCleanup
}

// ProjectGitCleanupExecutor resolves the saved Git credential and submits the isolated write.
type ProjectGitCleanupExecutor struct {
	*Broker
	resolver      pipelinegit.GitExecutionAuthResolver
	managedGitHub bool
	managedGitLab bool
}

func (b *Broker) ProjectGitCleanupExecutor(resolver pipelinegit.GitExecutionAuthResolver, managedGitHub, managedGitLab bool) *ProjectGitCleanupExecutor {
	return &ProjectGitCleanupExecutor{Broker: b, resolver: resolver, managedGitHub: managedGitHub, managedGitLab: managedGitLab}
}

func (e *ProjectGitCleanupExecutor) SupportsDelegatedProjectGitCleanup() bool {
	return e != nil && e.Broker != nil && e.resolver != nil
}

func (e *ProjectGitCleanupExecutor) SupportsDelegatedProjectGitCleanupSource(kind model.DataSourceType, managed bool) bool {
	if !e.SupportsDelegatedProjectGitCleanup() {
		return false
	}
	_, versionedDispatch := e.dispatcher.(gitLabProjectCleanupDispatcher)
	switch kind {
	case model.DataSourceTypeGit, model.DataSourceTypeGithub, model.DataSourceTypeGitlab:
		return (!managed || (kind == model.DataSourceTypeGithub && e.managedGitHub) ||
			(kind == model.DataSourceTypeGitlab && e.managedGitLab && versionedDispatch)) &&
			e.registry.Availability(kind, connector.StoredMethod(kind, "")).Code == connector.Available
	default:
		return false
	}
}

func (e *ProjectGitCleanupExecutor) ExecuteDelegatedProjectGitCleanup(ctx context.Context, claim authorization.DeletedProjectCleanupClaim, args model.ProjectGitCleanupArgs) error {
	kind := args.GitSourceType()
	managedGitLab := args.Provider.GitLabAccountID != ""
	if !e.SupportsDelegatedProjectGitCleanupSource(kind, args.Provider.GitHubInstallationID > 0 || managedGitLab) || !providercall.HasCheck(ctx) || !args.Delegated ||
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
	if !managedGitLab {
		ctx = datasourcessvc.WithProjectGitCleanupCredential(ctx, args.Provider)
		ctx = datasourcessvc.WithGitExecutionCredentialCheck(ctx, args.Provider.CredentialVersion, func(ctx context.Context, version string) error {
			if version != args.Provider.CredentialVersion {
				return authorization.ErrQueuedAuthorityLost
			}
			return providercall.Check(ctx)
		})
	}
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
	if err := providercall.Check(ctx); err != nil {
		return err
	}
	requestKind := kindDelegatedProjectGitCleanup
	if managedGitLab {
		requestKind = kindDelegatedProjectGitLabCleanup
	}
	_, err = e.submitAndWait(ctx, args.OrganizationSlug.String(), requestKind, pipelinegit.RemoteProjectGitCleanupRequest{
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
	admittedSlug, _, _ := strings.Cut(args.Provider.CredentialVersion, "/")
	updatedAt, err := time.Parse(time.RFC3339Nano, auth.GitCredentialRevision)
	if err != nil || auth.GitCredentialSlug == "" || auth.DataSourceType != args.GitSourceType() || !auth.GitWritable ||
		auth.GitDataSourceSlug != args.DataSourceSlug.String() || auth.GitCredentialSlug != admittedSlug ||
		credentialssvc.RuntimeCredentialVersion(slug.Slug(auth.GitCredentialSlug), updatedAt) != auth.CredentialReference ||
		auth.GitConfigurationHash != args.Provider.ConfigDigest || model.GitConfigurationHash(auth.ConfigJSON) != args.Provider.ConfigDigest {
		return authorization.ErrQueuedAuthorityLost
	}
	var gitLabExpiry *time.Time
	if args.Provider.GitLabAccountID != "" {
		if auth.ProviderAPI == nil {
			return authorization.ErrQueuedAuthorityLost
		}
		gitLabExpiry = &auth.ProviderAPI.ExpiresAt
	} else if auth.CredentialReference != args.Provider.CredentialVersion {
		return authorization.ErrQueuedAuthorityLost
	}
	claim, err := projectGitCleanupClaim(request)
	if err != nil {
		return err
	}
	bound, err := requestrepo.New().BindDelegatedProjectGitCleanup(ctx, tx, id, claim, auth.GitCredentialSlug, updatedAt, auth.GitHubCleanupExpiresAt, gitLabExpiry)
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
