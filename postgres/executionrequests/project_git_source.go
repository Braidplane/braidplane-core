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
)

type ProjectGitSourceTarget struct {
	GitBranchTarget
	Project                  slug.Slug
	ProjectTarget            string
	Repository               string
	Branch                   string
	PipelineDir              string
	ExpectedProjectUpdatedAt time.Time
}

type ProjectGitSourceAuthorization struct {
	Project     model.AuthorizationFacts `json:"project"`
	Source      model.AuthorizationFacts `json:"source"`
	Replacement bool                     `json:"replacement"`
}

func (Repository) BindDelegatedProjectGitSource(ctx context.Context, tx postgres.DBTX, target ProjectGitSourceTarget) (bool, error) {
	binding := target.Authority
	rows, err := dbgen.New(tx).BindDelegatedProjectGitSource(ctx, dbgen.BindDelegatedProjectGitSourceParams{
		RequestID:                pgtype.UUID{Bytes: target.RequestID.UUID, Valid: true},
		ProjectSlug:              target.Project.String(),
		Operation:                target.Operation,
		ProjectTargetID:          target.ProjectTarget,
		SourceSlug:               target.Source.String(),
		SourceTargetID:           binding.TargetID,
		Repository:               target.Repository,
		Branch:                   target.Branch,
		PipelineDirectory:        target.PipelineDir,
		ExpectedProjectUpdatedAt: pgtype.Timestamptz{Time: target.ExpectedProjectUpdatedAt, Valid: !target.ExpectedProjectUpdatedAt.IsZero()},
		SourceType:               target.SourceType.String(),
		Config:                   target.Config,
		ConnectionRevision:       target.ConnectionRevision,
		CredentialSlug:           target.Credential,
		CredentialUpdatedAt:      pgtype.Timestamptz{Time: target.CredentialUpdatedAt, Valid: true},
		GrantID:                  binding.GrantID, CredentialHash: binding.CredentialHash,
		Issuer: binding.Issuer, Audience: binding.Audience, PrincipalID: binding.PrincipalID,
		OrganizationID: binding.OrganizationID, OperationScopeKey: binding.OperationScopeKey,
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

func (Repository) ClaimedProjectGitSourceAuthorization(ctx context.Context, db postgres.DBTX, id, claim uuid.UUID, userScope, machineScope, pipelineDir, projectPermission string) (ProjectGitSourceAuthorization, error) {
	raw, err := dbgen.New(db).ClaimedProjectGitSourceAuthorization(ctx, dbgen.ClaimedProjectGitSourceAuthorizationParams{
		RequestID:  pgtype.UUID{Bytes: id.UUID, Valid: true},
		ClaimToken: pgtype.UUID{Bytes: claim.UUID, Valid: true},
		UserScope:  userScope, MachineScope: machineScope,
		PipelineDirectory: pipelineDir, ProjectPermission: projectPermission,
	})
	var facts ProjectGitSourceAuthorization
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
