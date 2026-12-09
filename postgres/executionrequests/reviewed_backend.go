package executionrequests

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
)

// ReviewedBackendTarget is the exact project and static GitHub connection reviewed by the browser.
type ReviewedBackendTarget struct {
	Org, Project, Source, Credential     slug.Slug
	ProjectUpdatedAt                     *time.Time
	SourceUpdatedAt, CredentialUpdatedAt time.Time
	ConnectionRevision                   int64
}

func (Repository) BindReviewedBackend(ctx context.Context, tx postgres.DBTX, id uuid.UUID, target ReviewedBackendTarget) (bool, error) {
	project := pgtype.Text{String: target.Project.String(), Valid: target.Project != ""}
	bound, err := dbgen.New(tx).BindReviewedBackendExecution(ctx, dbgen.BindReviewedBackendExecutionParams{
		RequestID: pgtype.UUID{Bytes: id.UUID, Valid: true},
		OrgSlug:   target.Org.String(), ProjectSlug: project, SourceSlug: target.Source.String(), CredentialSlug: target.Credential.String(),
		ProjectUpdatedAt: postgres.ToNullableTimestamptz(target.ProjectUpdatedAt), SourceUpdatedAt: postgres.ToTimestamptz(target.SourceUpdatedAt),
		CredentialUpdatedAt: postgres.ToTimestamptz(target.CredentialUpdatedAt), ConnectionRevision: target.ConnectionRevision,
	})
	if err != nil {
		return false, xerror.Unexpected().With(err)
	}
	return bound == 1, nil
}

func (Repository) CheckReviewedBackendDispatch(ctx context.Context, db postgres.DBTX, id, claim uuid.UUID) (bool, error) {
	allowed, err := dbgen.New(db).CheckReviewedBackendDispatch(ctx, dbgen.CheckReviewedBackendDispatchParams{
		RequestID: pgtype.UUID{Bytes: id.UUID, Valid: true}, ClaimToken: pgtype.UUID{Bytes: claim.UUID, Valid: true},
	})
	if err != nil {
		return false, xerror.Unexpected().With(err)
	}
	return allowed, nil
}
