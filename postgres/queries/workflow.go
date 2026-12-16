package queries

import (
	"context"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
)

type WorkflowTarget struct {
	Org, Source, Operation slug.Slug
}

type WorkflowState struct {
	Provider, Revision, Digest string
	Active                     bool
	UpdatedAt                  time.Time
	Settings, Decision         []byte
}

func (t WorkflowTarget) Load(ctx context.Context, db postgres.DBTX) (WorkflowState, error) {
	r, err := dbgen.New(db).GoogleWorkflowTarget(ctx, dbgen.GoogleWorkflowTargetParams{OrgSlug: t.Org, SourceSlug: t.Source, OperationSlug: t.Operation})
	if err != nil {
		return WorkflowState{}, err
	}
	return WorkflowState{Provider: r.Provider, Revision: r.Revision, Digest: r.Digest, Active: r.IsActive && r.CredentialStatus == "active", UpdatedAt: r.UpdatedAt.Time, Settings: r.Settings, Decision: r.Decision}, nil
}

func (t WorkflowTarget) Save(ctx context.Context, db postgres.DBTX, raw []byte, digest, previous string) (int64, error) {
	return dbgen.New(db).SetGoogleWorkflowDecision(ctx, dbgen.SetGoogleWorkflowDecisionParams{OrgSlug: t.Org, SourceSlug: t.Source, OperationSlug: t.Operation, Decision: raw, Digest: digest, PreviousDigest: previous})
}
