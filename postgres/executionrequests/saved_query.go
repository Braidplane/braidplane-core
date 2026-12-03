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

type SavedQueryTarget struct {
	RequestID            uuid.UUID
	Query                slug.Slug
	QueryUpdatedAt       time.Time
	Statement            string
	Config               []byte
	ConnectionRevision   int64
	Credential           string
	CredentialUpdatedAt  time.Time
	Authority            mcpauth.QueuedAuthorization
	GitHubBinding        model.GitHubFileReadBinding
	GitHubTokenExpiresAt time.Time
	GitLabAccountID      string
	WorkspaceAccountID   string
	BigQueryAccountID    string
}

func (Repository) BindDelegatedSavedQuery(ctx context.Context, tx postgres.DBTX, target SavedQueryTarget) (bool, error) {
	binding := target.Authority
	rows, err := dbgen.New(tx).BindDelegatedSavedQuery(ctx, dbgen.BindDelegatedSavedQueryParams{
		RequestID: pgtype.UUID{Bytes: target.RequestID.UUID, Valid: true},
		QuerySlug: target.Query.String(), QueryUpdatedAt: pgtype.Timestamptz{Time: target.QueryUpdatedAt, Valid: true},
		Statement: target.Statement, ExpectedConfig: target.Config, ConnectionRevision: target.ConnectionRevision, CredentialSlug: target.Credential,
		CredentialUpdatedAt: pgtype.Timestamptz{Time: target.CredentialUpdatedAt, Valid: true},
		GrantID:             binding.GrantID, CredentialHash: binding.CredentialHash,
		Issuer: binding.Issuer, Audience: binding.Audience, PrincipalID: binding.PrincipalID,
		OrganizationID: binding.OrganizationID, TargetID: binding.TargetID, OperationScopeKey: binding.OperationScopeKey,
		GithubInstallationID: pgtype.Int8{Int64: target.GitHubBinding.InstallationID, Valid: target.GitHubBinding.InstallationID > 0},
		GithubAccountID:      pgtype.Int8{Int64: target.GitHubBinding.AccountID, Valid: target.GitHubBinding.AccountID > 0},
		GithubTokenExpiresAt: pgtype.Timestamptz{Time: target.GitHubTokenExpiresAt, Valid: !target.GitHubTokenExpiresAt.IsZero()},
		GitlabAccountID:      pgtype.Text{String: target.GitLabAccountID, Valid: target.GitLabAccountID != ""},
		WorkspaceAccountID:   pgtype.Text{String: target.WorkspaceAccountID, Valid: target.WorkspaceAccountID != ""},
		BigqueryAccountID:    pgtype.Text{String: target.BigQueryAccountID, Valid: target.BigQueryAccountID != ""},
	})
	if err != nil {
		return false, xerror.Unexpected().With(err)
	}
	return rows == 1, nil
}

func (Repository) ClaimedSavedQueryAuthorization(ctx context.Context, db postgres.DBTX, id, claim uuid.UUID, userScope, machineScope string) (model.AuthorizationFacts, error) {
	raw, err := dbgen.New(db).ClaimedSavedQueryAuthorization(ctx, dbgen.ClaimedSavedQueryAuthorizationParams{
		RequestID: pgtype.UUID{Bytes: id.UUID, Valid: true}, ClaimToken: pgtype.UUID{Bytes: claim.UUID, Valid: true},
		UserScope: userScope, MachineScope: machineScope,
	})
	var facts model.AuthorizationFacts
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
