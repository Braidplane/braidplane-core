package pipelinesvc

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

type triggerPinCaptureRecorder struct {
	Service
	scope   ExecutionScope
	version string
	review  model.PipelineTriggerReviewedPin
}

func (r *triggerPinCaptureRecorder) RetainReviewedTriggerPin(_ context.Context, org, project, env, pipeline slug.Slug, version string, review model.PipelineTriggerReviewedPin) (authorization.StandingScheduleDeployment, error) {
	r.scope = ExecutionScope{Org: org, Project: project, Environment: env, Pipeline: pipeline}
	r.version = version
	r.review = review
	return authorization.StandingScheduleDeployment{}, ErrDeploymentPreviewStale
}

func TestReviewedTriggerPinDelegationPreservesReview(t *testing.T) {
	t.Parallel()
	review := model.PipelineTriggerReviewedPin{DeploymentRevision: 3, PreviewDigest: "preview", CompiledPlanDigest: "compiled"}
	retain := func(base Service) error {
		capture, err := (ServiceWithLogging{_base: base}).RetainReviewedTriggerPin(t.Context(), "org", "ops", "dev", "sync", "saved", review)
		require.Zero(t, capture)
		return err
	}
	require.ErrorIs(t, retain(nil), ErrTriggerPinReviewRequired)
	recorder := &triggerPinCaptureRecorder{}
	require.ErrorIs(t, retain(recorder), ErrDeploymentPreviewStale)
	require.Equal(t, ExecutionScope{Org: "org", Project: "ops", Environment: "dev", Pipeline: "sync"}, recorder.scope)
	require.Equal(t, "saved", recorder.version)
	require.Equal(t, review, recorder.review)
}
