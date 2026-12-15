package executionrequests

import (
	"context"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
)

func workflowID(id uuid.UUID) pgtype.UUID { return pgtype.UUID{Bytes: id.UUID, Valid: true} }

func (Repository) WorkflowDispatchStatus(ctx context.Context, db postgres.DBTX, id, claim, nonce uuid.UUID) (int32, error) {
	status, err := dbgen.New(db).WorkflowDispatchStatus(ctx, dbgen.WorkflowDispatchStatusParams{RequestID: workflowID(id), ClaimToken: workflowID(claim), Nonce: workflowID(nonce)})
	if err != nil {
		return -1, xerror.Unexpected().With(err)
	}
	return status, nil
}

func (Repository) PendingWorkflowDispatch(ctx context.Context, db postgres.DBTX, org slug.Slug, id uuid.UUID) (uuid.UUID, error) {
	n, err := dbgen.New(db).PendingWorkflowDispatch(ctx, dbgen.PendingWorkflowDispatchParams{OrgSlug: org, RequestID: workflowID(id)})
	if xerror.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, nil
	}
	if err != nil {
		return uuid.Nil, xerror.Unexpected().With(err)
	}
	return uuid.UUID{UUID: n.Bytes}, nil
}

func (Repository) AnswerWorkflowDispatch(ctx context.Context, db postgres.DBTX, org slug.Slug, id, nonce uuid.UUID, allowed bool) error {
	err := dbgen.New(db).AnswerWorkflowDispatch(ctx, dbgen.AnswerWorkflowDispatchParams{OrgSlug: org, RequestID: workflowID(id), Nonce: workflowID(nonce), Allowed: allowed})
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	return nil
}
