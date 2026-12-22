package pipelinesvc

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/pipelineruns"
	pipelinesrepo "github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/postgres/proofreceipts"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime"
)

func TestTriggerProofStopsOnMissingScheduleAuthority(t *testing.T) {
	t.Parallel()
	target := authorization.StandingTriggerTarget{Org: "acme", Project: "data", Environment: "dev", Trigger: "daily", Pipeline: "sync", Revision: 2}
	run := slug.Slug("daily-sync")
	actor := model.UserEventActor("editor")
	ctx := authorization.WithStandingSchedulePublication(t.Context(), target, run, 42, actor)
	runtime := &fakePipelineRuntime{}
	svc := &service{txm: &recordingPipelineGitTxManager{}, runtime: runtime}
	source := pipelinerun.RunSourceSummary{Type: model.PipelineRunSourceTypeSchedule, ActorType: actor.Type, ActorSlug: actor.Slug, Schedule: &pipelinerun.RunSourceScheduleSummary{TriggerSlug: "daily", TriggerRevision: 1}}
	execute := func() error {
		_, err := svc.executeResolvedVersion(ctx, "acme", "data", "dev", &pipelinesrepo.PipelineVersion{PipelineSlug: "sync", SpecHash: "deployed"}, nil, &run, actor, source, nil, false, nil, pipelinerun.IncrementalRunOptions{}, nil)
		require.ErrorIs(t, err, ErrPipelineExecutionNotStarted)
		return err
	}
	require.ErrorIs(t, execute(), authorization.ErrQueuedDelegationDenied)
	source.Schedule.TriggerRevision = target.Revision
	// The transaction fixture cannot supply an owned pin. Never use an unpinned version.
	require.ErrorIs(t, execute(), xerror.Unexpected())
	require.Zero(t, runtime.executeCalls)
}

func TestTriggerProofClaimFailuresDoNotCreateAnotherAttempt(t *testing.T) {
	t.Parallel()
	at := time.Now().UTC()
	deployment := &pipelinesrepo.PipelineDeployment{ID: 5, Revision: 3, PipelineSlug: "sync", CurrentVersionID: 9, CurrentVersionSpecHash: "deployed", DeployedAt: at}
	version := &pipelinesrepo.PipelineVersion{ID: 9, PipelineSlug: "sync", SpecHash: "deployed", SpecJSONB: mustJSON(t, testPipelineSpecWithSlug("sync"))}
	link := &proofreceipts.LifecycleLink{Identifier: deploymentLinkIdentifier("sync", deployment), SpecHash: "deployed"}
	run := slug.Slug("scheduled-sync")
	source := pipelinerun.NormalizeAttemptSource(pipelinerun.RunSourceSummary{Type: model.PipelineRunSourceTypeSchedule}, run)
	jobID := int64(42)
	for _, tc := range []struct {
		name, status                   string
		readErr, pinErr, linkErr, want error
		pins, executions               int
	}{
		{"read interrupted", "", context.Canceled, nil, nil, context.Canceled, 0, 0},
		{"already terminal", "succeeded", nil, nil, nil, pipelineruns.ErrRunAlreadyExists, 0, 0},
		{"pin interrupted", "running", nil, context.Canceled, nil, context.Canceled, 1, 0},
		{"receipt removed after claim", "running", nil, nil, proofreceipts.ErrLifecycleLinkNotFound, ErrExecutionPaused, 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pins := 0
			repo := &fakeRunRepository{
				findRunBySlugFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, string) (*pipelineruns.PipelineRun, error) {
					return &pipelineruns.PipelineRun{PipelineSlug: "sync", WorkerJobID: &jobID, Source: source, Status: tc.status, StartedAt: at}, tc.readErr
				},
				completeRunFn: func(_ context.Context, _ postgres.DBTX, _, _, _ slug.Slug, got string, params *pipelineruns.CompleteRunParams) (*pipelineruns.PipelineRun, error) {
					pins++
					require.Equal(t, run.String(), got)
					require.Equal(t, version.ID, params.PipelineVersionID)
					return &pipelineruns.PipelineRun{}, tc.pinErr
				},
				createRunFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, *pipelineruns.CreateRunParams) (*pipelineruns.PipelineRun, error) {
					t.Fatal("trigger intake already owns this attempt")
					return nil, errFakeRepositoryMethodNotUsed
				},
			}
			runtime := &fakePipelineRuntime{executeFn: func(context.Context, pipelineruntime.RunRequest) (*pipelineruntime.RunOutcome, error) {
				return nil, ErrExecutionPaused
			}}
			svc := &service{admission: testAdmissionService(), runtime: runtime, txm: &recordingPipelineGitTxManager{}, executionClock: fixedClock{at: at}, runRepo: repo, proofLinks: failingProofRunLinks{deployment: link, err: tc.linkErr}}
			_, err := svc.executeResolvedVersion(t.Context(), "acme", "data", "dev", version, deployment, &run, model.SystemEventActor(), source, nil, false, nil, pipelinerun.IncrementalRunOptions{}, nil)
			require.ErrorIs(t, err, tc.want)
			require.ErrorIs(t, err, ErrPipelineExecutionNotStarted)
			require.Equal(t, tc.pins, pins)
			require.Equal(t, tc.executions, runtime.executeCalls)
		})
	}
}

func TestExecutionHistoryRejectsUnrepresentableRuntimeOutcome(t *testing.T) {
	t.Parallel()
	actor := model.UserEventActor("editor")
	version := &pipelinesrepo.PipelineVersion{ID: 9, PipelineSlug: "sync", SpecHash: "deployed", SpecJSONB: mustJSON(t, testPipelineSpecWithSlug("sync"))}
	for _, tc := range []struct {
		name    string
		outcome *pipelineruntime.RunOutcome
		want    error
	}{
		{"absent", nil, xerror.Unexpected()},
		{"step count overflow", &pipelineruntime.RunOutcome{Metadata: pipelineruntime.RunOutcomeMetadata{StepCount: math.MaxInt32 + 1}}, xerror.InvalidInput(xerror.PipelineRun)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runtime := &fakePipelineRuntime{executeFn: func(context.Context, pipelineruntime.RunRequest) (*pipelineruntime.RunOutcome, error) {
				return tc.outcome, nil
			}}
			svc := &service{admission: testAdmissionService(), runtime: runtime, executionClock: fixedClock{at: time.Now().UTC()}}
			detail, err := svc.executeResolvedVersion(t.Context(), "acme", "data", "dev", version, nil, nil, actor, testRunSource(actor), nil, false, nil, pipelinerun.IncrementalRunOptions{}, nil)
			require.Nil(t, detail)
			require.ErrorIs(t, err, ErrPipelineExecutionFailed)
			require.ErrorIs(t, err, tc.want)
			require.NotErrorIs(t, err, ErrPipelineExecutionNotStarted)
			require.Equal(t, 1, runtime.executeCalls)
		})
	}
}

type interruptedRunProofRead struct{ noopProofLinks }

func (interruptedRunProofRead) FindRunLink(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*proofreceipts.LifecycleLink, error) {
	return nil, context.DeadlineExceeded
}

func TestExecutionHistoryDiscardsIncompleteRunEvidence(t *testing.T) {
	t.Parallel()
	digest := "resolution"
	for _, tc := range []struct {
		name, run     string
		row           *pipelineruns.PipelineRun
		readErr, want error
	}{
		{"lookup interrupted", "scheduled", nil, context.Canceled, context.Canceled},
		{"missing run", "scheduled", nil, nil, ErrPipelineRunNotFound},
		{"invalid run identity", "invalid run", &pipelineruns.PipelineRun{Timeline: []byte("{}")}, nil, ErrPipelineRunNotFound},
		{"invalid resolved pipeline", "scheduled", &pipelineruns.PipelineRun{Timeline: []byte("{}"), PipelineSlug: "invalid pipeline", DeploymentResolutionDigest: &digest}, nil, ErrPipelineRunNotFound},
		{"proof read interrupted", "scheduled", &pipelineruns.PipelineRun{Timeline: []byte("{}"), PipelineSlug: "sync"}, nil, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &fakeRunRepository{findRunBySlugFn: func(_ context.Context, _ postgres.DBTX, _, _, _ slug.Slug, run string) (*pipelineruns.PipelineRun, error) {
				require.Equal(t, tc.run, run)
				return tc.row, tc.readErr
			}}
			svc := &service{runRepo: repo, txm: &recordingPipelineGitTxManager{}, proofLinks: interruptedRunProofRead{}}
			detail, err := svc.GetRun(t.Context(), "acme", "data", "dev", tc.run)
			require.ErrorIs(t, err, tc.want)
			require.Nil(t, detail)
		})
	}
}
