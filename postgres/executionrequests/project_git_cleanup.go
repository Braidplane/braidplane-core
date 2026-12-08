package executionrequests

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
)

type ProjectGitCleanupClaim struct {
	JobID       int64
	Attempt     int32
	AttemptedAt time.Time
	Args        []byte
}

type ProjectGitCleanupAuthorization struct {
	Project model.AuthorizationFacts `json:"project"`
	Source  model.AuthorizationFacts `json:"source"`
}

func (Repository) BindDelegatedProjectGitCleanup(ctx context.Context, tx postgres.DBTX, id uuid.UUID, claim ProjectGitCleanupClaim, credential string, credentialAt time.Time, githubExpiry, gitLabExpiry *time.Time) (bool, error) {
	var githubExpires, gitLabExpires pgtype.Timestamptz
	if githubExpiry != nil {
		githubExpires = pgtype.Timestamptz{Time: *githubExpiry, Valid: true}
	}
	if gitLabExpiry != nil {
		gitLabExpires = pgtype.Timestamptz{Time: *gitLabExpiry, Valid: true}
	}
	rows, err := dbgen.New(tx).BindDelegatedProjectGitCleanup(ctx, dbgen.BindDelegatedProjectGitCleanupParams{
		RequestID: pgtype.UUID{Bytes: id.UUID, Valid: true}, CleanupArgs: claim.Args, GithubTokenExpiresAt: githubExpires, GitlabTokenExpiresAt: gitLabExpires,
		JobID: claim.JobID, Attempt: claim.Attempt, AttemptedAt: pgtype.Timestamptz{Time: claim.AttemptedAt, Valid: true},
		CredentialSlug: credential, CredentialUpdatedAt: pgtype.Timestamptz{Time: credentialAt, Valid: true},
	})
	if err != nil {
		return false, xerror.Unexpected().With(err)
	}
	return rows == 1, nil
}

func (Repository) ClaimedProjectGitCleanupAuthorization(ctx context.Context, db postgres.DBTX, id, lease uuid.UUID, claim ProjectGitCleanupClaim, userScope, machineScope string) (ProjectGitCleanupAuthorization, error) {
	var facts ProjectGitCleanupAuthorization
	raw, err := dbgen.New(db).ClaimedProjectGitCleanupAuthorization(ctx, dbgen.ClaimedProjectGitCleanupAuthorizationParams{
		RequestID: pgtype.UUID{Bytes: id.UUID, Valid: true}, ClaimToken: pgtype.UUID{Bytes: lease.UUID, Valid: true},
		JobID: claim.JobID, Attempt: claim.Attempt, AttemptedAt: pgtype.Timestamptz{Time: claim.AttemptedAt, Valid: true},
		CleanupArgs: claim.Args, UserScope: userScope, MachineScope: machineScope,
	})
	if err != nil {
		return facts, xerror.Unexpected().With(err)
	}
	if len(raw) != 0 {
		if err := json.Unmarshal(raw, &facts); err != nil {
			return facts, xerror.Unexpected().With(err)
		}
	}
	return facts, nil
}
