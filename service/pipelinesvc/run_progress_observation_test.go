package pipelinesvc

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	run "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/pipelineruns"
)

func TestRunProgressEvidenceAcrossPages(t *testing.T) {
	t.Parallel()
	now := time.Unix(100, 0).UTC()
	start, end := now.Add(-time.Second), now.Add(time.Second)
	timeline := run.RunTimeline{
		Events: []run.TimelineEvent{
			{Type: "run_started", At: start},
			{Type: "step_started", Step: "read", At: start},
			{Type: "step_succeeded", Step: "read", Status: "succeeded", At: now},
		},
		StructuralChecks: []run.StructuralCheck{{StartedAt: &start, CompletedAt: &end}},
	}
	progress, err := projectRunProgress(&pipelineruns.PipelineRun{Status: "running", StepCount: 2}, timeline, 0, 1, end)
	require.NoError(t, err)
	require.True(t, progress.HasMore)
	require.Nil(t, progress.CurrentStep)
	require.Equal(t, 1, progress.CompletedSteps)
	require.Equal(t, 1, progress.PendingSteps)
	require.Equal(t, &end, progress.ObservedAt)
	require.Equal(t, run.WorkerLivenessUnavailable, progress.WorkerLiveness)
}

func TestRunProgressEvidenceReadFailures(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name         string
		lookup, want error
	}{
		{"missing", pipelineruns.ErrRunNotFound, ErrPipelineRunNotFound},
		{"interrupted", context.Canceled, context.Canceled},
		{"corrupt timeline", nil, xerror.Unexpected()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := service{txm: fakePipelineStoreTxManager{}, runRepo: &fakeRunRepository{findRunBySlugFn: func(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, string) (*pipelineruns.PipelineRun, error) {
				if tc.lookup != nil {
					return nil, tc.lookup
				}
				return &pipelineruns.PipelineRun{Timeline: []byte("{")}, nil
			}}}
			progress, err := svc.GetRunProgress(t.Context(), "org", "ops", "dev", "attempt", 0, 10)
			require.ErrorIs(t, err, tc.want)
			require.Nil(t, progress)
		})
	}
}
