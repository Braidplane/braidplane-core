package pipelinesvc

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/eventtest"
	run "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/pipelineruns"
	"github.com/Braidplane/braidplane-core/postgres/pipelines"
)

func TestRecoveryFenceReadFailureAbortsIntent(t *testing.T) {
	t.Parallel()
	actor := model.UserEventActor("alice")
	events := &fakePipelineEventRecorder{}
	tx := &recordingPipelineGitTxManager{}
	version := &pipelines.PipelineVersion{ID: 7, SpecHash: "saved", SpecJSONB: mustJSON(t, testPipelineSpec())}
	store := recoveryProtectedStore{runtimeBoundaryPipelineStore: &runtimeBoundaryPipelineStore{version: version}}
	pipeline := testPipelineSpec().Metadata.Slug.String()
	svc := service{
		pipelineStore: store, proofLinks: newTestProofLinks(), admission: testAdmissionService(), txm: tx, executionClock: fixedClock{at: time.Unix(100, 0)}, eventProducer: eventtest.NewProducer(events),
		runRepo: &fakeRunRepository{
			findRunBySlugFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, string) (*pipelineruns.PipelineRun, error) {
				return &pipelineruns.PipelineRun{PipelineSlug: pipeline, PipelineVersionID: 7, PipelineVersionSpecHash: "saved", EnvironmentSlug: "dev", RunSlug: "prior", Status: "failed", Timeline: mustJSON(t, run.RunTimeline{Failure: &run.FailureContext{ReasonCode: run.FailureReasonCodeWorkerOwnershipLost}})}, nil
			},
			lockRecoveryFenceFn: func(_ context.Context, _ postgres.DBTX, org, project, env slug.Slug, attempt string) error {
				require.Equal(t, []slug.Slug{"org", "ops", "dev"}, []slug.Slug{org, project, env})
				require.Equal(t, "prior", attempt)
				return context.DeadlineExceeded
			},
		},
	}
	detail, err := svc.RecoverRun(t.Context(), "org", "ops", "dev", "prior", nil, actor, testRunSource(actor))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Nil(t, detail)
	require.ErrorIs(t, tx.rollbackErr, context.DeadlineExceeded)
	require.Empty(t, events.calls)
	pipeline = "invalid pipeline"
	detail, err = svc.RecoverRun(t.Context(), "org", "ops", "dev", "prior", nil, actor, testRunSource(actor))
	require.ErrorIs(t, err, xerror.Unexpected())
	require.Nil(t, detail)
	require.Equal(t, 1, tx.calls)
	require.Empty(t, events.calls)
}
