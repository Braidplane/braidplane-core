package jobs

import (
	"slices"
	"time"

	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelineruntime "github.com/Braidplane/braidplane-core/pkg/pipeline/runtime"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

const (
	PipelineRunQueue                = "pipeline_run"
	LegacyDelegatedPipelineRunQueue = "pipeline_run_delegated"
	DelegatedPipelineRunQueue       = "pipeline_run_delegated_v2"
	StandingCompletionRunQueue      = "pipeline_run_completion_standing_v1"
)

// FTPArtifactProducer binds a delegated manual run to one qualified saved write.
type FTPArtifactProducer struct {
	Scope           string    `json:"scope"`
	DataSource      slug.Slug `json:"data_source"`
	WriteQuery      slug.Slug `json:"write_query"`
	WriteQueryID    int64     `json:"write_query_id"`
	BindingRevision string    `json:"binding_revision"`
}

// PipelineRunExecutionArgs is the durable River payload for one manually started run.
type PipelineRunExecutionArgs struct {
	WorkflowUse                *pipelinerun.WorkflowUse          `json:"workflow_use,omitempty"`
	FTPArtifactProducer        *FTPArtifactProducer              `json:"ftp_artifact_producer,omitempty"`
	Delegated                  bool                              `json:"delegated,omitempty"`
	StandingCompletion         bool                              `json:"standing_completion,omitempty"`
	CompletionSnapshotID       int                               `json:"completion_snapshot_id,omitempty"`
	ScheduledAt                time.Time                         `json:"scheduled_at,omitempty"`
	DeploymentResolutionDigest *string                           `json:"deployment_resolution_digest,omitempty"`
	OrganizationSlug           slug.Slug                         `json:"organization_slug" river:"unique"`
	ProjectSlug                slug.Slug                         `json:"project_slug" river:"unique"`
	EnvironmentSlug            slug.Slug                         `json:"environment_slug" river:"unique"`
	PipelineSlug               slug.Slug                         `json:"pipeline_slug" river:"unique"`
	PipelineVersionHash        string                            `json:"pipeline_version_hash" river:"unique"`
	RunSlug                    slug.Slug                         `json:"run_slug" river:"unique"`
	AcceptedAt                 time.Time                         `json:"accepted_at"`
	Actor                      model.EventActor                  `json:"actor"`
	Source                     pipelinerun.RunSourceSummary      `json:"source"`
	Incremental                pipelinerun.IncrementalRunOptions `json:"incremental,omitempty"`
	RuntimeInput               pipelineruntime.Input             `json:"runtime_input,omitempty"`
	ProtectedEnvironment       bool                              `json:"protected_environment"`
}

// Kind returns the stable River job kind for manual pipeline run execution.
func (PipelineRunExecutionArgs) Kind() string {
	return "pipeline_run_execution"
}

// InsertOpts schedules manual/API run work on the pipeline run queue.
func (a PipelineRunExecutionArgs) InsertOpts() river.InsertOpts {
	opts := river.InsertOpts{
		Queue:       PipelineRunQueue,
		ScheduledAt: a.ScheduledAt,
		UniqueOpts: river.UniqueOpts{
			ByArgs:  true,
			ByState: rivertype.UniqueOptsByStateDefault(),
		},
	}
	if a.FTPArtifactProducer != nil {
		opts.MaxAttempts = 1
	}
	if a.StandingCompletion {
		// River finalizes by job ID. Pristine repairs must use a fresh ID after a rescue.
		opts.MaxAttempts = 1
		opts.UniqueOpts.ByState = slices.DeleteFunc(opts.UniqueOpts.ByState, func(state rivertype.JobState) bool { return state == rivertype.JobStateCompleted })
	}
	return opts
}
