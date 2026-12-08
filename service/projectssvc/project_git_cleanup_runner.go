package projectssvc

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

// RemoteProjectGitCleanupExecutor carries a checked claim to isolated Git execution.
type RemoteProjectGitCleanupExecutor interface {
	SupportsDelegatedProjectGitCleanup() bool
	SupportsDelegatedProjectGitCleanupSource(kind model.DataSourceType, managedGitHub bool) bool
	ExecuteDelegatedProjectGitCleanup(context.Context, authorization.DeletedProjectCleanupClaim, model.ProjectGitCleanupArgs) error
}

type ProjectGitCleanupRunner struct {
	txm    postgres.TransactionManager
	remote RemoteProjectGitCleanupExecutor
}

func NewProjectGitCleanupRunner(txm postgres.TransactionManager, remote RemoteProjectGitCleanupExecutor) (*ProjectGitCleanupRunner, error) {
	if txm == nil || remote == nil || !remote.SupportsDelegatedProjectGitCleanup() {
		return nil, xerror.ExecutionUnavailable().Detail("delegated project Git cleanup is unavailable")
	}
	return &ProjectGitCleanupRunner{txm: txm, remote: remote}, nil
}

func projectGitCleanupAuthorization(args jobs.ProjectGitCleanupArgs) authorization.Input {
	return authorization.QueuedActorInput(authorization.Input{
		OrgSlug: &args.OrganizationSlug, Operation: authorization.OperationCleanupDeletedProjectRemoteFiles,
		Action: model.Delete, Resource: model.ResourceProjects,
		Target: model.AuthorizationTarget{Kind: "projects", Slug: args.ProjectSlug, ProjectSlug: args.ProjectSlug},
	}, args.Actor)
}

// Execute binds dispatch to the exact River claim, original grant and saved Git source.
func (r *ProjectGitCleanupRunner) Execute(ctx context.Context, claim authorization.DeletedProjectCleanupClaim, args jobs.ProjectGitCleanupArgs) error {
	kind := model.ProjectGitCleanupArgs(args).GitSourceType()
	if !args.Delegated || !r.remote.SupportsDelegatedProjectGitCleanupSource(kind, args.Provider.GitHubInstallationID > 0) || args.SourceID <= 0 ||
		args.CredentialID <= 0 || args.Repository == "" || len(args.Files) == 0 {
		return authorization.ErrQueuedDelegationDenied
	}
	input := projectGitCleanupAuthorization(args)
	check := func(ctx context.Context, reserve bool) error {
		return r.txm.RunInTx(postgres.WithConsistentSnapshot(postgres.WithoutTransaction(ctx)), func(ctx context.Context, tx postgres.DBTX) error {
			if err := authorization.CheckQueuedDeletedProjectCleanup(ctx, tx, claim, input, model.ProjectGitCleanupArgs(args)); err != nil {
				return err
			}
			queries := dbgen.New(tx)
			source, err := queries.FindQueuedProjectGitCleanupSource(ctx, dbgen.FindQueuedProjectGitCleanupSourceParams{
				OrgSlug: args.OrganizationSlug, SourceSlug: args.DataSourceSlug, SourceID: args.SourceID,
				CredentialID: args.CredentialID, ConnectionRevision: args.ConnectionRevision,
			})
			if xerror.Is(err, pgx.ErrNoRows) {
				return authorization.ErrQueuedAuthorityLost
			}
			if err != nil {
				return xerror.Unexpected().With(err)
			}
			current := model.GitProviderBinding{
				Provider: source.SourceType, ConfigDigest: model.GitConfigurationHash(source.Config),
				CredentialVersion:    credentialssvc.RuntimeCredentialVersion(source.CredentialSlug, source.CredentialUpdatedAt.Time),
				GitHubInstallationID: source.GithubInstallationID, GitHubAccountID: source.GithubAccountID,
				ProviderRepositoryID: source.GithubRepositoryID, GitHubRepositoryName: source.GithubRepositoryName,
			}
			if current != args.Provider {
				return authorization.ErrQueuedAuthorityLost
			}
			repository, err := projectGitCleanupRepository(source.Config, current)
			if err != nil || repository != args.Repository {
				return authorization.ErrQueuedAuthorityLost
			}
			if current.GitHubInstallationID > 0 {
				attemptedAt := pgtype.Timestamptz{Time: claim.AttemptedAt, Valid: true}
				var reserved bool
				if reserve {
					rows, err := queries.ReserveProjectGitCleanupCredential(ctx, dbgen.ReserveProjectGitCleanupCredentialParams{
						JobID: claim.JobID, Attempt: claim.Attempt, AttemptedAt: attemptedAt, CredentialUpdatedAt: source.CredentialUpdatedAt,
					})
					if err != nil {
						return xerror.Unexpected().With(err)
					}
					reserved = rows == 1
				} else {
					reserved, err = queries.HasProjectGitCleanupCredentialReservation(ctx, dbgen.HasProjectGitCleanupCredentialReservationParams{
						JobID: claim.JobID, Attempt: claim.Attempt, AttemptedAt: attemptedAt,
					})
					if err != nil {
						return xerror.Unexpected().With(err)
					}
				}
				if !reserved {
					return authorization.ErrQueuedAuthorityLost
				}
			}
			return nil
		})
	}
	if err := check(ctx, true); err != nil {
		return err
	}
	ctx = providercall.WithCheck(ctx, func(ctx context.Context) error { return check(ctx, false) })
	return r.remote.ExecuteDelegatedProjectGitCleanup(ctx, claim, model.ProjectGitCleanupArgs(args))
}
