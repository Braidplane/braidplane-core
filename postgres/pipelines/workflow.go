package pipelines

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
)

type WorkflowTarget struct {
	Org, Project, Environment, Pipeline slug.Slug
	Resolution                          string
}

type WorkflowState struct {
	Settings, Decision, Schedules []byte
	Revision                      int64
	Digest                        string
}

func (t WorkflowTarget) Load(ctx context.Context, db postgres.DBTX) (WorkflowState, error) {
	r, err := dbgen.New(db).GooglePipelineTarget(ctx, dbgen.GooglePipelineTargetParams{OrgSlug: t.Org, ProjectSlug: t.Project, EnvironmentSlug: t.Environment, PipelineSlug: t.Pipeline.String(), Resolution: t.Resolution})
	if err != nil {
		return WorkflowState{}, err
	}
	return WorkflowState{Settings: r.Settings, Decision: r.Decision, Schedules: r.Schedules, Revision: r.Revision, Digest: r.Digest}, nil
}

func (t WorkflowTarget) Save(ctx context.Context, db postgres.DBTX, state WorkflowState, raw []byte, digest string) (int64, error) {
	return dbgen.New(db).SetGooglePipelineDecision(ctx, dbgen.SetGooglePipelineDecisionParams{OrgSlug: t.Org, ProjectSlug: t.Project, EnvironmentSlug: t.Environment, PipelineSlug: t.Pipeline.String(), Resolution: t.Resolution, Decision: raw, Digest: digest, PreviousDigest: state.Digest, Revision: state.Revision})
}
