package pipelinesinkeffects

import (
	"context"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Braidplane/braidplane-core/pkg/pipeline/postgresreceipt"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
)

type ReceiptRoot struct {
	Scope        int64
	Organization int32
	Run          string
}

type ReceiptStep struct {
	ID                        uuid.UUID
	Step                      slug.Slug
	Pin                       postgresreceipt.Pin
	Generation                int64
	State, Owner, OwnerStatus string
	Spent                     bool
}

func LockRoot(ctx context.Context, db postgres.DBTX, c *run.ReplayCheckpoint, attempt string) (ReceiptRoot, error) {
	o := c.PostgresReceipts.Origin
	row, err := dbgen.New(db).LockReceiptRoot(ctx, dbgen.LockReceiptRootParams{
		Attempt: attempt, OrgSlug: c.OrgSlug, ProjectSlug: c.ProjectSlug, EnvironmentSlug: c.EnvironmentSlug, RootRun: o.Root,
		VersionID: o.Version, PipelineSlug: c.Pipeline.Metadata.Slug.String(), PlanDigest: c.DeploymentResolutionDigest,
	})
	if err != nil || int64(row.OrganizationID) != o.Organization || int64(row.ProjectID) != o.Project || int64(row.EnvironmentID) != o.Environment || int64(row.PipelineID) != o.Pipeline {
		return ReceiptRoot{}, xerror.ReplayUnsafe().With(err)
	}
	return ReceiptRoot{Scope: row.ScopeID, Organization: row.OrganizationID, Run: o.Root}, nil
}

func (r ReceiptRoot) Reserve(ctx context.Context, db postgres.DBTX, step slug.Slug, pin postgresreceipt.Pin) error {
	n, err := dbgen.New(db).ReserveReceiptStep(ctx, dbgen.ReserveReceiptStepParams{
		OrganizationID: r.Organization, ScopeID: r.Scope, RootRun: pgtype.Text{String: r.Run, Valid: true}, Step: step.String(),
		Claim: pgtype.UUID{Bytes: uuid.New().UUID, Valid: true}, EffectKey: pin.Key, Target: pin.Target, Digest: pin.Digest,
	})
	return changed(n, 1, err)
}

func (r ReceiptRoot) Steps(ctx context.Context, db postgres.DBTX) ([]ReceiptStep, error) {
	rows, err := dbgen.New(db).LockReceiptSteps(ctx, dbgen.LockReceiptStepsParams{OrganizationID: r.Organization, ScopeID: r.Scope, RootRun: r.Run})
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	steps := make([]ReceiptStep, 0, len(rows))
	for _, row := range rows {
		step, err := slug.New(row.SinkStepSlug)
		if err != nil || !row.ReceiptClaim.Valid {
			return nil, xerror.ReplayUnsafe()
		}
		steps = append(steps, ReceiptStep{
			ID: uuid.UUID{UUID: row.ReceiptClaim.Bytes}, Step: step,
			Pin:        postgresreceipt.Pin{Key: row.IdempotencyKey, Target: row.ReceiptTarget.String, Digest: row.ReceiptDigest.String},
			Generation: row.ReceiptGeneration, State: row.State, Spent: row.ReceiptSpent, Owner: row.OwnerRunSlug.String, OwnerStatus: row.PreviousStatus.String,
		})
	}
	return steps, nil
}

func (r ReceiptRoot) Take(ctx context.Context, db postgres.DBTX, previous ReceiptStep, attempt string, count int) error {
	n, err := dbgen.New(db).TakeReceiptOwnership(ctx, dbgen.TakeReceiptOwnershipParams{OrganizationID: r.Organization, ScopeID: r.Scope, RootRun: r.Run, Previous: previous.Owner, Generation: previous.Generation, Attempt: attempt})
	return changed(n, int64(count), err)
}

func (s ReceiptStep) Guard(ctx context.Context, db postgres.DBTX, org slug.Slug) (int, bool, error) {
	row, err := dbgen.New(db).GuardReceiptStep(ctx, dbgen.GuardReceiptStepParams{
		OrgSlug: org, Claim: pgtype.UUID{Bytes: s.ID.UUID, Valid: true}, Generation: s.Generation, Step: s.Step.String(), EffectKey: s.Pin.Key, Target: s.Pin.Target, Digest: s.Pin.Digest,
	})
	if err != nil || row.State != s.State {
		return 0, false, xerror.ReplayUnsafe().With(err)
	}
	return row.ID, row.ReceiptSpent, nil
}

func (s ReceiptStep) Transition(ctx context.Context, db postgres.DBTX, org slug.Slug, id int, next, decision string, consume bool) error {
	n, err := dbgen.New(db).TransitionReceiptStep(ctx, dbgen.TransitionReceiptStepParams{
		OrgSlug: org, Claim: pgtype.UUID{Bytes: s.ID.UUID, Valid: true}, Generation: s.Generation, EffectID: id, ExpectedState: s.State, NextState: next, Decision: decision, Consume: consume,
	})
	return changed(n, 1, err)
}

func changed(n, want int64, err error) error {
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	if n != want {
		return xerror.ReplayUnsafe()
	}
	return nil
}
