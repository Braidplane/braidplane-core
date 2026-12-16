package pipelineruntime

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	run "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	spec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/service/workflowuse"
)

func TestGoogleCheckpointRecoveryRequiresCurrentApproval(t *testing.T) {
	now := time.Now().UTC()
	for _, provider := range []string{"google_workspace", "bigquery"} {
		t.Run(provider, func(t *testing.T) {
			runner := mustNewRunner(t, &testutil.FakeQueryExecutor{}, &testutil.FakeClock{NowFn: func() time.Time { return now }})
			checkpoint := run.ReplayCheckpoint{CreatedAt: now, Pipeline: &spec.Pipeline{Steps: []spec.Step{{Kind: "query", Slug: "orders", Query: &spec.QueryRef{OperationType: provider}}}}, Results: map[slug.Slug]*run.StepResult{"orders": {}}}
			store := &fakeRunStore{checkpoints: map[string]run.ReplayCheckpoint{"original": checkpoint}}
			runner.store = store
			req := ReplayRequest{OrgSlug: "example", ProjectSlug: "sales", EnvironmentSlug: "prod", SourceRunSlug: "original", ReplayRunSlug: "again", InputMode: ReplayInputModePinned}
			_, err := runner.Recover(t.Context(), req)
			require.ErrorIs(t, err, workflowuse.ErrDenied)
			checks := 0
			ctx := workflowuse.WithGuard(t.Context(), workflowuse.Guard{Digest: "original-decision", ReplayDays: 1, Recheck: func(context.Context) error { checks++; return workflowuse.ErrDenied }})
			_, err = runner.Recover(ctx, req)
			require.ErrorIs(t, err, workflowuse.ErrDenied)
			require.Equal(t, 1, checks)
			checkpoint.CreatedAt = now.Add(-24 * time.Hour)
			store.checkpoints["original"] = checkpoint
			_, err = runner.Recover(ctx, req)
			require.ErrorIs(t, err, workflowuse.ErrDenied)
			require.Equal(t, 1, checks)
		})
	}
}
