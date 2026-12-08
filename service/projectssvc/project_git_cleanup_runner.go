package projectssvc

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5"

	gitconnector "github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/repostore"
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
	SupportsDelegatedProjectGitCleanupSource(model.DataSourceType) bool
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
	kind := model.ProjectGitCleanupArgs(args).StaticGitSourceType()
	if !args.Delegated || !r.remote.SupportsDelegatedProjectGitCleanupSource(kind) || args.SourceID <= 0 ||
		args.CredentialID <= 0 || args.Repository == "" || len(args.Files) == 0 {
		return authorization.ErrQueuedDelegationDenied
	}
	input := projectGitCleanupAuthorization(args)
	check := func(ctx context.Context) error {
		return r.txm.RunInTx(postgres.WithConsistentSnapshot(postgres.WithoutTransaction(ctx)), func(ctx context.Context, tx postgres.DBTX) error {
			if err := authorization.CheckQueuedDeletedProjectCleanup(ctx, tx, claim, input, model.ProjectGitCleanupArgs(args)); err != nil {
				return err
			}
			source, err := dbgen.New(tx).FindQueuedProjectGitCleanupSource(ctx, dbgen.FindQueuedProjectGitCleanupSourceParams{
				OrgSlug: args.OrganizationSlug, SourceSlug: args.DataSourceSlug, SourceID: args.SourceID,
				CredentialID: args.CredentialID, ConnectionRevision: args.ConnectionRevision,
			})
			if xerror.Is(err, pgx.ErrNoRows) {
				return authorization.ErrQueuedAuthorityLost
			}
			if err != nil {
				return xerror.Unexpected().With(err)
			}
			if source.SourceType != kind.String() || model.GitConfigurationHash(source.Config) != args.Provider.ConfigDigest ||
				credentialssvc.RuntimeCredentialVersion(source.CredentialSlug, source.CredentialUpdatedAt.Time) != args.Provider.CredentialVersion {
				return authorization.ErrQueuedAuthorityLost
			}
			var config gitconnector.Config
			if err := json.Unmarshal(source.Config, &config); err != nil || repostore.NormalizeRemoteURL(config.RepoURL) != args.Repository {
				return authorization.ErrQueuedAuthorityLost
			}
			return nil
		})
	}
	if err := check(ctx); err != nil {
		return err
	}
	return r.remote.ExecuteDelegatedProjectGitCleanup(providercall.WithCheck(ctx, check), claim, model.ProjectGitCleanupArgs(args))
}
