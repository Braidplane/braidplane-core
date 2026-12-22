package authorization

import (
	"context"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
)

type ReportingScope struct {
	Organization        int32
	Project, Attachment int64
}

func (s ReportingScope) Approve(ctx context.Context, tx postgres.DBTX, producer int64, name slug.Slug, policy []byte, actor string) (int, error) {
	id, err := dbgen.New(tx).ApproveReportingOutput(ctx, dbgen.ApproveReportingOutputParams{
		OrganizationID: s.Organization, ProjectID: s.Project, ProjectEnvironmentID: s.Attachment, PipelineSpecID: producer, Slug: name, Policy: policy, ApprovedBy: actor,
	})
	if err != nil {
		return 0, xerror.Unexpected().With(err)
	}
	return id, nil
}

func (s ReportingScope) Withdraw(ctx context.Context, tx postgres.DBTX, id int, name slug.Slug, actor string) error {
	_, err := dbgen.New(tx).WithdrawReportingOutput(ctx, dbgen.WithdrawReportingOutputParams{
		OrganizationID: pgtype.Int4{Int32: s.Organization, Valid: true}, ProjectEnvironmentID: pgtype.Int8{Int64: s.Attachment, Valid: true},
		OutputID: pgtype.Int8{Int64: int64(id), Valid: true}, Slug: pgtype.Text{String: name.String(), Valid: true}, WithdrawnBy: pgtype.Text{String: actor, Valid: true},
	})
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	return nil
}

func (s ReportingScope) Active(ctx context.Context, tx postgres.DBTX, id int) ([]byte, error) {
	data, err := dbgen.New(tx).ActiveReportingPolicy(ctx, dbgen.ActiveReportingPolicyParams{OrganizationID: s.Organization, ProjectEnvironmentID: s.Attachment, OutputID: id})
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	return data, nil
}

func (s ReportingScope) BindingActive(ctx context.Context, tx postgres.DBTX, source, query int64) (bool, error) {
	ok, err := dbgen.New(tx).ReportingBindingActive(ctx, dbgen.ReportingBindingActiveParams{OrganizationID: s.Organization, SourceID: source, QueryID: query})
	if err != nil {
		return false, xerror.Unexpected().With(err)
	}
	return ok, nil
}
