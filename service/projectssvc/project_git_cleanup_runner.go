package projectssvc

import (
	"context"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

// RemoteProjectGitCleanupExecutor carries a checked claim to isolated Git execution.
type RemoteProjectGitCleanupExecutor interface {
	SupportsDelegatedProjectGitCleanup() bool
	SupportsDelegatedProjectGitCleanupSource(kind model.DataSourceType, managed bool) bool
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
	managedGitLab := args.Provider.GitLabAccountID != ""
	managed := args.Provider.GitHubInstallationID > 0 || managedGitLab
	if !args.Delegated || !r.remote.SupportsDelegatedProjectGitCleanupSource(kind, managed) || args.SourceID <= 0 ||
		args.CredentialID <= 0 || args.Repository == "" || len(args.Files) == 0 {
		return authorization.ErrQueuedDelegationDenied
	}
	input := projectGitCleanupAuthorization(args)
	admittedSlug, _, _ := strings.Cut(args.Provider.CredentialVersion, "/")
	attemptedAt := pgtype.Timestamptz{Time: claim.AttemptedAt, Valid: true}
	reservationKey := dbgen.FindProjectGitCleanupCredentialReservationParams{
		JobID: claim.JobID, Attempt: claim.Attempt, AttemptedAt: attemptedAt,
	}
	check := func(ctx context.Context, reserve bool, requestedVersion string) (string, error) {
		return postgres.InTx(postgres.WithConsistentSnapshot(postgres.WithoutTransaction(ctx)), r.txm, func(ctx context.Context, tx postgres.DBTX) (string, error) {
			if err := authorization.CheckQueuedDeletedProjectCleanup(ctx, tx, claim, input, model.ProjectGitCleanupArgs(args)); err != nil {
				return "", err
			}
			queries := dbgen.New(tx)
			version, revision := args.Provider.CredentialVersion, args.ConnectionRevision
			switch {
			case reserve && managedGitLab:
				prior, err := queries.FindPriorProjectGitCleanupGitLabCredential(ctx, dbgen.FindPriorProjectGitCleanupGitLabCredentialParams{JobID: claim.JobID, Attempt: claim.Attempt})
				if err != nil && !xerror.Is(err, pgx.ErrNoRows) {
					return "", xerror.Unexpected().With(err)
				}
				if err == nil {
					version = credentialssvc.RuntimeCredentialVersion(slug.Slug(admittedSlug), prior.CredentialUpdatedAt.Time)
					revision = prior.GitlabConnectionRevision.Int64
				}
			case !reserve && managed:
				reservation, err := queries.FindProjectGitCleanupCredentialReservation(ctx, reservationKey)
				if xerror.Is(err, pgx.ErrNoRows) {
					return "", authorization.ErrQueuedAuthorityLost
				}
				if err != nil {
					return "", xerror.Unexpected().With(err)
				}
				if managedGitLab {
					if !reservation.GitlabConnectionRevision.Valid {
						return "", authorization.ErrQueuedAuthorityLost
					}
					version = credentialssvc.RuntimeCredentialVersion(slug.Slug(admittedSlug), reservation.CredentialUpdatedAt.Time)
					revision = reservation.GitlabConnectionRevision.Int64
				}
			}
			if requestedVersion != "" && requestedVersion != version {
				return "", authorization.ErrQueuedAuthorityLost
			}
			source, err := checkQueuedProjectGitCleanupSource(ctx, queries, args, version, revision)
			if err != nil {
				return "", err
			}
			if reserve && managed {
				rows, err := queries.ReserveProjectGitCleanupCredential(ctx, dbgen.ReserveProjectGitCleanupCredentialParams{
					JobID: claim.JobID, Attempt: claim.Attempt, AttemptedAt: attemptedAt, CredentialUpdatedAt: source.CredentialUpdatedAt,
					GitlabConnectionRevision: pgtype.Int8{Int64: revision, Valid: managedGitLab},
				})
				if err != nil {
					return "", xerror.Unexpected().With(err)
				}
				if rows != 1 {
					return "", authorization.ErrQueuedAuthorityLost
				}
			}
			return version, nil
		})
	}
	version, err := check(ctx, true, "")
	if err != nil {
		return err
	}
	ctx = providercall.WithCheck(ctx, func(ctx context.Context) error {
		_, err := check(ctx, false, "")
		return err
	})
	if managedGitLab {
		ctx = credentialssvc.WithGitLabRenewalRecorder(ctx, func(ctx context.Context, tx postgres.DBTX, previousAt, renewedAt time.Time) error {
			return recordProjectGitLabCleanupRenewal(ctx, tx, claim, input, args, reservationKey, previousAt, renewedAt)
		})
		binding := args.Provider
		binding.CredentialVersion = version
		ctx = datasourcessvc.WithProjectGitCleanupCredential(ctx, binding)
		ctx = datasourcessvc.WithGitExecutionCredentialCheck(ctx, version, func(ctx context.Context, renewed string) error {
			_, err := check(ctx, false, renewed)
			return err
		})
	}
	return r.remote.ExecuteDelegatedProjectGitCleanup(ctx, claim, model.ProjectGitCleanupArgs(args))
}

func checkQueuedProjectGitCleanupSource(ctx context.Context, queries *dbgen.Queries, args jobs.ProjectGitCleanupArgs, version string, revision int64) (dbgen.FindQueuedProjectGitCleanupSourceRow, error) {
	source, err := queries.FindQueuedProjectGitCleanupSource(ctx, dbgen.FindQueuedProjectGitCleanupSourceParams{
		OrgSlug: args.OrganizationSlug, SourceSlug: args.DataSourceSlug, SourceID: args.SourceID, CredentialID: args.CredentialID,
	})
	if xerror.Is(err, pgx.ErrNoRows) {
		return source, authorization.ErrQueuedAuthorityLost
	}
	if err != nil {
		return source, xerror.Unexpected().With(err)
	}
	current := model.GitProviderBinding{
		Provider: source.SourceType, ConfigDigest: model.GitConfigurationHash(source.Config),
		CredentialVersion:    credentialssvc.RuntimeCredentialVersion(source.CredentialSlug, source.CredentialUpdatedAt.Time),
		GitHubInstallationID: source.GithubInstallationID, GitHubAccountID: source.GithubAccountID,
		ProviderRepositoryID: source.ProviderRepositoryID, GitHubRepositoryName: source.GithubRepositoryName,
		GitLabAccountID: source.GitlabAccountID,
	}
	expected := args.Provider
	expected.CredentialVersion = version
	if current != expected || source.ConnectionTestRevision != revision {
		return source, authorization.ErrQueuedAuthorityLost
	}
	repository, err := projectGitCleanupRepository(source.Config, current)
	if err != nil || repository != args.Repository {
		return source, authorization.ErrQueuedAuthorityLost
	}
	return source, nil
}

func recordProjectGitLabCleanupRenewal(ctx context.Context, tx postgres.DBTX, claim authorization.DeletedProjectCleanupClaim, input authorization.Input, args jobs.ProjectGitCleanupArgs, key dbgen.FindProjectGitCleanupCredentialReservationParams, previousAt, renewedAt time.Time) error {
	// Keep the provider's rotation even if authority for this job was lost during the exchange.
	if err := authorization.CheckQueuedDeletedProjectCleanup(ctx, tx, claim, input, model.ProjectGitCleanupArgs(args)); err != nil {
		if xerror.Is(err, authorization.ErrQueuedAuthorityLost) || xerror.Is(err, authorization.ErrQueuedDelegationDenied) {
			return nil
		}
		return err
	}
	queries := dbgen.New(tx)
	reservation, err := queries.FindProjectGitCleanupCredentialReservation(ctx, key)
	if xerror.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	if !reservation.GitlabConnectionRevision.Valid || !reservation.CredentialUpdatedAt.Time.Equal(previousAt) {
		return nil
	}
	admittedSlug, _, _ := strings.Cut(args.Provider.CredentialVersion, "/")
	renewedVersion := credentialssvc.RuntimeCredentialVersion(slug.Slug(admittedSlug), renewedAt)
	revision := reservation.GitlabConnectionRevision.Int64
	if _, err := checkQueuedProjectGitCleanupSource(ctx, queries, args, renewedVersion, revision+1); err != nil {
		if xerror.Is(err, authorization.ErrQueuedAuthorityLost) {
			return nil
		}
		return err
	}
	_, err = queries.AdvanceProjectGitCleanupGitLabCredential(ctx, dbgen.AdvanceProjectGitCleanupGitLabCredentialParams{
		JobID: claim.JobID, Attempt: claim.Attempt, AttemptedAt: key.AttemptedAt,
		PreviousAt:                 reservation.CredentialUpdatedAt,
		RenewedAt:                  pgtype.Timestamptz{Time: renewedAt, Valid: true},
		PreviousConnectionRevision: revision,
	})
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	return nil
}
