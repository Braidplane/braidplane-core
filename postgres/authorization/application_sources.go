package authorization

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
)

type (
	ApplicationRepository = dbgen.ApplicationRepositoryRow
	CaptureBinding        = dbgen.ApplicationCaptureBindingRow
)

func (s ReportingScope) Repository(ctx context.Context, tx postgres.DBTX, source slug.Slug) (ApplicationRepository, error) {
	row, err := dbgen.New(tx).ApplicationRepository(ctx, dbgen.ApplicationRepositoryParams{OrganizationID: s.Organization, ProjectID: int(s.Project), Source: source})
	if err != nil {
		return ApplicationRepository{}, xerror.Unexpected().With(err)
	}
	return row, nil
}

func (s PublicationScope) Register(ctx context.Context, tx postgres.DBTX, env slug.Slug, id int64) (int, error) {
	n, err := dbgen.New(tx).RegisterApplicationTarget(ctx, dbgen.RegisterApplicationTargetParams{OrganizationID: s.Organization, ProjectID: s.Project, Attachment: int(s.Attachment), Environment: env, EnvironmentID: id, App: s.Name.String()})
	if err != nil {
		return 0, xerror.Unexpected().With(err)
	}
	return n, nil
}

func (s PublicationScope) ApproveQuery(ctx context.Context, tx postgres.DBTX, dataset, revision, actor string, approval []byte) error {
	err := dbgen.New(tx).SaveApplicationQueryApproval(ctx, dbgen.SaveApplicationQueryApprovalParams{OrganizationID: s.Organization, ProjectID: s.Project, Attachment: s.Attachment, TargetID: s.Target, Dataset: dataset, Revision: revision, Actor: actor, Approval: approval})
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	return nil
}

func (s PublicationScope) QueryApproval(ctx context.Context, tx postgres.DBTX, dataset, revision string) ([]byte, error) {
	b, err := dbgen.New(tx).CurrentApplicationQueryApproval(ctx, dbgen.CurrentApplicationQueryApprovalParams{OrganizationID: s.Organization, ProjectID: s.Project, Attachment: s.Attachment, TargetID: s.Target, Dataset: dataset, Revision: revision})
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	return b, nil
}

func (s PublicationScope) WithdrawQuery(ctx context.Context, tx postgres.DBTX, dataset, revision, actor string) error {
	n, err := dbgen.New(tx).WithdrawApplicationQueryApproval(ctx, dbgen.WithdrawApplicationQueryApprovalParams{OrganizationID: s.Organization, ProjectID: s.Project, Attachment: s.Attachment, TargetID: s.Target, Dataset: dataset, Revision: revision, Actor: actor})
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	if n != 1 {
		return xerror.Unexpected()
	}
	return nil
}

func (s ReportingScope) Capture(ctx context.Context, tx postgres.DBTX, producer, policy string) (CaptureBinding, error) {
	row, err := dbgen.New(tx).ApplicationCaptureBinding(ctx, dbgen.ApplicationCaptureBindingParams{OrganizationID: s.Organization, ProjectID: s.Project, Attachment: s.Attachment, Producer: producer, PolicyName: policy})
	if err != nil {
		return CaptureBinding{}, xerror.Unexpected().With(err)
	}
	return row, nil
}
