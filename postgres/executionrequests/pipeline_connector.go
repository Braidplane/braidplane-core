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

type PipelineConnectorTarget struct {
	JobID                 int64
	StandingSchedule      bool
	CompletionAttempt     int32
	CompletionAttemptedAt time.Time
	ConfigDigest          string
	ConnectionRevision    int64
	Source, Credential    slug.Slug
	Type                  model.DataSourceType
	CredentialRevision    time.Time
	ReadOnly              bool
	GitHub                model.GitHubFileReadBinding
	GitHubTokenExpiresAt  time.Time
	GitLabAccountID       string
	BigQueryAccountID     string
}

type PipelineConnectorAuthorization struct {
	Pipeline                     model.AuthorizationFacts `json:"pipeline"`
	Delivery                     model.AuthorizationFacts `json:"delivery"`
	StandingCreate               model.AuthorizationFacts `json:"standing_create"`
	StandingUpdate               model.AuthorizationFacts `json:"standing_update"`
	StandingCompletion           model.AuthorizationFacts `json:"standing_completion"`
	StandingCompletionUpstream   model.AuthorizationFacts `json:"standing_completion_upstream"`
	StandingCompletionDownstream model.AuthorizationFacts `json:"standing_completion_downstream"`
	StandingScope                string                   `json:"standing_scope"`
}

func (Repository) BindDelegatedPipelineConnector(ctx context.Context, tx postgres.DBTX, id uuid.UUID, t PipelineConnectorTarget) (bool, error) {
	rows, err := dbgen.New(tx).BindDelegatedPipelineConnector(ctx, dbgen.BindDelegatedPipelineConnectorParams{
		RequestID: pgtype.UUID{Bytes: id.UUID, Valid: true}, JobID: t.JobID,
		StandingSchedule:      t.StandingSchedule,
		CompletionAttempt:     pgtype.Int4{Int32: t.CompletionAttempt, Valid: t.CompletionAttempt > 0},
		CompletionAttemptedAt: pgtype.Timestamptz{Time: t.CompletionAttemptedAt, Valid: !t.CompletionAttemptedAt.IsZero()},
		SourceSlug:            t.Source, SourceType: t.Type.String(), ConfigDigest: t.ConfigDigest, ConnectionRevision: t.ConnectionRevision,
		CredentialSlug: t.Credential, CredentialRevision: pgtype.Timestamptz{Time: t.CredentialRevision, Valid: true}, ReadOnly: t.ReadOnly,
		GithubInstallationID: pgtype.Int8{Int64: t.GitHub.InstallationID, Valid: t.GitHub.InstallationID > 0},
		GithubAccountID:      pgtype.Int8{Int64: t.GitHub.AccountID, Valid: t.GitHub.AccountID > 0},
		GithubTokenExpiresAt: pgtype.Timestamptz{Time: t.GitHubTokenExpiresAt, Valid: !t.GitHubTokenExpiresAt.IsZero()},
		GitlabAccountID:      pgtype.Text{String: t.GitLabAccountID, Valid: t.GitLabAccountID != ""},
		BigqueryAccountID:    pgtype.Text{String: t.BigQueryAccountID, Valid: t.BigQueryAccountID != ""},
	})
	if err != nil {
		return false, xerror.Unexpected().With(err)
	}
	return rows == 1, nil
}

func (Repository) ClaimedPipelineConnectorAuthorization(ctx context.Context, db postgres.DBTX, id, claim uuid.UUID, t PipelineConnectorTarget, userScope, machineScope string) (PipelineConnectorAuthorization, error) {
	raw, err := dbgen.New(db).ClaimedPipelineConnectorAuthorization(ctx, dbgen.ClaimedPipelineConnectorAuthorizationParams{
		RequestID: pgtype.UUID{Bytes: id.UUID, Valid: true}, ClaimToken: pgtype.UUID{Bytes: claim.UUID, Valid: true},
		JobID: t.JobID, SourceSlug: t.Source.String(), SourceType: t.Type.String(), ConfigDigest: t.ConfigDigest,
		CredentialSlug: t.Credential.String(), CredentialRevision: pgtype.Timestamptz{Time: t.CredentialRevision, Valid: true}, ReadOnly: t.ReadOnly,
		UserScope: userScope, MachineScope: machineScope,
	})
	var facts PipelineConnectorAuthorization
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
