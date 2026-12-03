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

type ProposalRefreshTarget struct {
	RequestID           uuid.UUID
	JobID               int64
	QueuedArgs          []byte
	Provider            string
	ConfigDigest        string
	CredentialSlug      string
	CredentialUpdatedAt time.Time
}

func (Repository) BindDelegatedProposalRefresh(ctx context.Context, tx postgres.DBTX, target ProposalRefreshTarget) (bool, error) {
	rows, err := dbgen.New(tx).BindDelegatedProposalRefresh(ctx, dbgen.BindDelegatedProposalRefreshParams{
		RequestID: pgtype.UUID{Bytes: target.RequestID.UUID, Valid: true}, JobID: target.JobID,
		QueuedArgs: target.QueuedArgs, Provider: target.Provider, ConfigDigest: target.ConfigDigest,
		CredentialSlug: target.CredentialSlug, CredentialUpdatedAt: pgtype.Timestamptz{Time: target.CredentialUpdatedAt, Valid: true},
	})
	if err != nil {
		return false, xerror.Unexpected().With(err)
	}
	return rows == 1, nil
}

func (Repository) ClaimedProposalRefreshAuthorization(ctx context.Context, db postgres.DBTX, id, claim uuid.UUID, scope string) (model.AuthorizationFacts, error) {
	raw, err := dbgen.New(db).ClaimedProposalRefreshAuthorization(ctx, dbgen.ClaimedProposalRefreshAuthorizationParams{
		RequestID: pgtype.UUID{Bytes: id.UUID, Valid: true}, ClaimToken: pgtype.UUID{Bytes: claim.UUID, Valid: true}, OperationScope: scope,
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
