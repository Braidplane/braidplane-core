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

type SchemaTarget struct {
	RequestID            uuid.UUID
	JobID                int64
	SourceType           string
	Config               []byte
	Credential           string
	CredentialUpdatedAt  time.Time
	GitHubTokenExpiresAt time.Time
}

func (Repository) BindDelegatedSchema(ctx context.Context, tx postgres.DBTX, target SchemaTarget) (bool, error) {
	rows, err := dbgen.New(tx).BindDelegatedSchema(ctx, dbgen.BindDelegatedSchemaParams{
		RequestID: pgtype.UUID{Bytes: target.RequestID.UUID, Valid: true},
		JobID:     target.JobID, SourceType: target.SourceType, ExpectedConfig: target.Config,
		CredentialSlug:       target.Credential,
		CredentialUpdatedAt:  pgtype.Timestamptz{Time: target.CredentialUpdatedAt, Valid: true},
		GithubTokenExpiresAt: pgtype.Timestamptz{Time: target.GitHubTokenExpiresAt, Valid: !target.GitHubTokenExpiresAt.IsZero()},
	})
	if err != nil {
		return false, xerror.Unexpected().With(err)
	}
	return rows == 1, nil
}

func (Repository) ClaimedSchemaAuthorization(ctx context.Context, db postgres.DBTX, id, claim uuid.UUID, userScope, machineScope string) (model.AuthorizationFacts, error) {
	raw, err := dbgen.New(db).ClaimedSchemaAuthorization(ctx, dbgen.ClaimedSchemaAuthorizationParams{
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
