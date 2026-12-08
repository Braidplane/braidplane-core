package executionrequests

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
	"github.com/Braidplane/braidplane-core/postgres/mcpauth"
)

type GitBranchTarget struct {
	RequestID            uuid.UUID
	Operation            string
	Source               slug.Slug
	SourceType           model.DataSourceType
	Config               []byte
	ConnectionRevision   int64
	Credential           string
	CredentialUpdatedAt  time.Time
	Authority            mcpauth.QueuedAuthorization
	GitHubBinding        model.GitHubFileReadBinding
	GitHubTokenExpiresAt time.Time
	GitLabAccountID      string
}

func (Repository) BindDelegatedGitBranch(ctx context.Context, tx postgres.DBTX, target GitBranchTarget) (bool, error) {
	binding := target.Authority
	rows, err := dbgen.New(tx).BindDelegatedGitBranch(ctx, dbgen.BindDelegatedGitBranchParams{
		RequestID:  pgtype.UUID{Bytes: target.RequestID.UUID, Valid: true},
		Operation:  target.Operation,
		SourceSlug: target.Source.String(), SourceType: target.SourceType.String(),
		Config: target.Config, ConnectionRevision: target.ConnectionRevision, CredentialSlug: target.Credential,
		CredentialUpdatedAt: pgtype.Timestamptz{Time: target.CredentialUpdatedAt, Valid: true},
		GrantID:             binding.GrantID, CredentialHash: binding.CredentialHash,
		Issuer: binding.Issuer, Audience: binding.Audience, PrincipalID: binding.PrincipalID,
		OrganizationID: binding.OrganizationID, TargetID: binding.TargetID, OperationScopeKey: binding.OperationScopeKey,
		GithubInstallationID: pgtype.Int8{Int64: target.GitHubBinding.InstallationID, Valid: target.GitHubBinding.InstallationID > 0},
		GithubAccountID:      pgtype.Int8{Int64: target.GitHubBinding.AccountID, Valid: target.GitHubBinding.AccountID > 0},
		GithubTokenExpiresAt: pgtype.Timestamptz{Time: target.GitHubTokenExpiresAt, Valid: !target.GitHubTokenExpiresAt.IsZero()},
		GitlabAccountID:      pgtype.Text{String: target.GitLabAccountID, Valid: target.GitLabAccountID != ""},
	})
	if err != nil {
		return false, xerror.Unexpected().With(err)
	}
	return rows == 1, nil
}

func (Repository) ClaimedGitBranchAuthorization(ctx context.Context, db postgres.DBTX, id, claim uuid.UUID, userScope, machineScope, operation string) (model.AuthorizationFacts, error) {
	raw, err := dbgen.New(db).ClaimedGitBranchAuthorization(ctx, dbgen.ClaimedGitBranchAuthorizationParams{
		RequestID: pgtype.UUID{Bytes: id.UUID, Valid: true}, ClaimToken: pgtype.UUID{Bytes: claim.UUID, Valid: true},
		UserScope: userScope, MachineScope: machineScope, Operation: operation,
	})
	var facts model.AuthorizationFacts
	if err != nil {
		return facts, err
	}
	if len(raw) != 0 {
		err = json.Unmarshal(raw, &facts)
	}
	return facts, err
}
