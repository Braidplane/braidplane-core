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
	StandingPreflight    bool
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
		JobID:     target.JobID, SourceType: target.SourceType, ExpectedConfig: target.Config, StandingPreflight: target.StandingPreflight,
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

type StandingSchemaScopes struct {
	UserRefresh, MachineRefresh         string
	UserCreate, UserUpdate              string
	MachineCreate, MachineUpdate        string
	UserReviewedPin, MachineReviewedPin string
}

type StandingSchemaAuthorization struct {
	DataSource    model.AuthorizationFacts `json:"datasources"`
	Pipeline      model.AuthorizationFacts `json:"deployed_pipelines"`
	TriggerCreate model.AuthorizationFacts `json:"project_environments"`
	TriggerUpdate model.AuthorizationFacts `json:"pipeline_triggers"`
	Operation     string                   `json:"trigger_operation"`
}

func (Repository) ClaimedStandingSchemaAuthorization(ctx context.Context, db postgres.DBTX, id, claim uuid.UUID, scopes StandingSchemaScopes) (StandingSchemaAuthorization, error) {
	raw, err := dbgen.New(db).ClaimedStandingSchemaAuthorization(ctx, dbgen.ClaimedStandingSchemaAuthorizationParams{
		RequestID: pgtype.UUID{Bytes: id.UUID, Valid: true}, ClaimToken: pgtype.UUID{Bytes: claim.UUID, Valid: true},
		UserRefreshScope: scopes.UserRefresh, MachineRefreshScope: scopes.MachineRefresh,
		UserCreateScope: scopes.UserCreate, UserUpdateScope: scopes.UserUpdate,
		MachineCreateScope: scopes.MachineCreate, MachineUpdateScope: scopes.MachineUpdate,
		UserReviewedPinScope: scopes.UserReviewedPin, MachineReviewedPinScope: scopes.MachineReviewedPin,
	})
	var facts StandingSchemaAuthorization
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
