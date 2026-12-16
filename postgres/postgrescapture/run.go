package postgrescapture

import (
	"context"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
)

// Run binds a capture request to the same scope as its terminal record.
type Run struct {
	Org, Project, Environment slug.Slug
	Pipeline, Step, Ref       slug.Slug
	Version                   int64
	Slug                      string
}

// VerifySetupBinding checks the proposed owner before a slot exists. It
// cannot replace the locked enrollment and scope check during reservation.
func VerifySetupBinding(ctx context.Context, db postgres.DBTX, owner Owner, run Run) error {
	if !owner.valid() || run.Slug == "" || owner.SourceStepSlug != run.Step.String() || int64(owner.PipelineVersionID) != run.Version {
		return ErrOwnership
	}
	binding, err := dbgen.New(db).ResolvePostgresCaptureBinding(ctx, dbgen.ResolvePostgresCaptureBindingParams{
		OrgSlug: run.Org, ProjectSlug: run.Project, EnvironmentSlug: run.Environment,
		PipelineSlug: run.Pipeline, PipelineVersionID: run.Version, RefSlug: run.Ref,
	})
	if xerror.Is(err, pgx.ErrNoRows) {
		return ErrOwnership
	}
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	if binding.OrganizationID != owner.OrganizationID || binding.ProjectEnvironmentID != owner.ProjectEnvironmentID ||
		binding.DataSourceID != owner.DataSourceID || binding.DataSourceRefID != owner.DataSourceRefID {
		return ErrOwnership
	}
	return nil
}

func VerifyRun(ctx context.Context, db postgres.DBTX, key ClaimKey, run Run) error {
	ok, err := dbgen.New(db).VerifyPostgresCaptureRun(ctx, dbgen.VerifyPostgresCaptureRunParams{
		OrganizationID: key.OrganizationID,
		Generation:     pgtype.UUID{Bytes: key.Generation, Valid: true},
		ClaimToken:     pgtype.UUID{Bytes: key.Token, Valid: true},
		OrgSlug:        run.Org, ProjectSlug: run.Project, EnvironmentSlug: run.Environment,
		RunSlug: run.Slug, PipelineSlug: run.Pipeline.String(), PipelineVersionID: run.Version,
		SourceStepSlug: run.Step.String(), RefSlug: run.Ref,
	})
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	if !ok {
		return ErrOwnership
	}
	return nil
}

// VerifyScope checks the run against the enrolled source. An empty token
// requires an idle owner. After claiming, pass the reader's full key.
func VerifyScope(ctx context.Context, db postgres.DBTX, owner Owner, key ClaimKey, run Run) error {
	if owner.OrganizationID != key.OrganizationID || run.Slug == "" || owner.SourceStepSlug != run.Step.String() || int64(owner.PipelineVersionID) != run.Version {
		return ErrOwnership
	}
	ok, err := dbgen.New(db).VerifyPostgresCaptureScope(ctx, dbgen.VerifyPostgresCaptureScopeParams{
		OrganizationID: owner.OrganizationID, ProjectEnvironmentID: owner.ProjectEnvironmentID,
		DataSourceID: owner.DataSourceID, DataSourceRefID: owner.DataSourceRefID,
		Generation: pgtype.UUID{Bytes: key.Generation, Valid: true},
		ClaimToken: pgtype.UUID{Bytes: key.Token, Valid: key.Token != [16]byte{}},
		SystemID:   strconv.FormatUint(owner.SystemID, 10),
		SlotName:   owner.SlotName, SourceDigest: owner.Digest[:], SourceStepSlug: owner.SourceStepSlug,
		OrgSlug: run.Org, ProjectSlug: run.Project, EnvironmentSlug: run.Environment, RefSlug: run.Ref,
		PipelineSlug: run.Pipeline.String(), PipelineVersionID: run.Version,
	})
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	if !ok {
		return ErrOwnership
	}
	return nil
}
