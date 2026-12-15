package workflowuse

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
)

func Latest(ctx context.Context, tx postgres.DBTX, org, workflow slug.Slug) (int64, []byte, error) {
	row, err := dbgen.New(tx).LatestWorkflowUseDecision(ctx, dbgen.LatestWorkflowUseDecisionParams{OrgSlug: org, WorkflowKey: string(workflow)})
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil, nil
	}
	if err != nil {
		return 0, nil, xerror.Unexpected().With(err)
	}
	return row.Revision, row.Decision, nil
}

func Append(ctx context.Context, tx postgres.DBTX, org, workflow slug.Slug, decision []byte) (int64, error) {
	rev, err := dbgen.New(tx).AppendWorkflowUseDecision(ctx, dbgen.AppendWorkflowUseDecisionParams{OrgSlug: org, WorkflowKey: string(workflow), Decision: decision})
	if err != nil {
		return 0, xerror.Unexpected().With(err)
	}
	return rev, nil
}
