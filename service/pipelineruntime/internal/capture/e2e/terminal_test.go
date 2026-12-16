package e2e

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	run "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	spec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/testutil/e2edb"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/pipelineruns"
	"github.com/Braidplane/braidplane-core/postgres/postgrescapture"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime/internal/capture"
)

func TestTerminalCapture(t *testing.T) {
	if testing.Short() {
		t.Skip("requires disposable PostgreSQL")
	}
	ctx := t.Context()
	pool := e2edb.OpenIsolatedPostgresPool(t, "terminal delivery")
	txm := postgres.NewTransactionManager(pool)
	store, owner, generation, f := seedReader(t, pool, txm)
	authorized := providercall.WithCheck(ctx, func(context.Context) error { return nil })
	resume := func() (capture.Reader, error) { return store.Resume(authorized, owner, generation) }
	org := owner.OrganizationID
	var tenant slug.Slug
	require.NoError(t, pool.QueryRow(ctx, "SELECT slug FROM organizations WHERE id=$1", org).Scan(&tenant))
	reader, err := resume()
	require.NoError(t, err)
	d := capture.Delivery{Reader: reader, RunSlug: "run-new", Step: "orders", Batch: capture.Batch{End: 20, Data: []byte("private-batch")}}
	p := &spec.Pipeline{Metadata: spec.Metadata{Slug: "pipeline-0"}, Steps: []spec.Step{
		{Kind: "query", Slug: "orders", Query: &spec.QueryRef{DataSourceSlug: "source", OperationType: spec.OperationTypeSQL, OperationRef: "read-orders"}},
		{Kind: "sink", Slug: "save", Sink: &spec.SinkSpec{DataSourceSlug: "target", OperationType: spec.OperationTypeSQL, OperationRef: "upsert", Input: &spec.StepInput{FromStep: "orders"}, IdempotencyClass: spec.SinkIdempotencyClassNaturallyIdempotent}},
	}}
	now := time.Now().UTC()
	result := &run.RunResult{
		Metadata: run.RunMetadata{ProjectSlug: "project", EnvironmentSlug: "dev", RunSlug: d.RunSlug, Status: "succeeded", PipelineVersionID: int64(f.Versions[0]), StepCount: 2},
		Timeline: run.RunTimeline{
			ProjectSlug: "project", EnvironmentSlug: "dev", PipelineSlug: p.Metadata.Slug, RunSlug: d.RunSlug, Status: "succeeded",
			Events: []run.TimelineEvent{
				{At: now, Type: "run_started"},
				{At: now, Step: "orders", Type: "step_succeeded", Status: "succeeded"},
				{At: now, Step: "save", Type: "step_succeeded", Status: "succeeded"},
				{At: now, Type: "run_completed", Status: "succeeded"},
			},
			Snapshots: []run.StepSnapshot{{Step: "save", Kind: "sink", Input: run.StepInputSnapshot{SinkDeliveryOutcome: "confirmed"}}},
		},
	}
	fail := true
	attempts := 0
	notifier := testutil.FakeRunSucceededNotifier{NotifyFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, string) error {
		attempts++
		if fail {
			return context.Canceled
		}
		return nil
	}}
	type terminal interface {
		PersistCapturedRun(context.Context, slug.Slug, slug.Slug, slug.Slug, *spec.Pipeline, *run.RunResult, capture.Delivery) error
	}
	writer, ok := pipelineruntime.NewRunStore(txm, pool, nil, notifier, pipelineruns.New()).(terminal)
	require.True(t, ok)
	write := func() error { return writer.PersistCapturedRun(ctx, tenant, "project", "dev", p, result, d) }
	result.Timeline.Snapshots[0].Input.SinkDeliveryOutcome = "no_op"
	require.Error(t, write())
	result.Timeline.Snapshots[0].Input.SinkDeliveryOutcome = "confirmed"
	p.Steps[0].Query.DataSourceSlug = "other"
	require.ErrorIs(t, write(), postgrescapture.ErrOwnership)
	p.Steps[0].Query.DataSourceSlug = "source"
	// A second valid tenant with its own matching project and environment
	// slugs must not be able to advance the first tenant's claim.
	var other slug.Slug
	require.NoError(t, pool.QueryRow(ctx, "SELECT slug FROM organizations WHERE id=$1", f.Org[1]).Scan(&other))
	p.Metadata.Slug, result.Timeline.PipelineSlug = "pipeline-3", "pipeline-3"
	result.Metadata.PipelineVersionID = int64(f.Versions[3])
	require.ErrorIs(t, writer.PersistCapturedRun(ctx, other, "project", "dev", p, result, d), postgrescapture.ErrOwnership)
	p.Metadata.Slug, result.Timeline.PipelineSlug = "pipeline-0", "pipeline-0"
	result.Metadata.PipelineVersionID = int64(f.Versions[0])
	result.Metadata.ReplayOfRunSlug = &d.RunSlug
	require.Error(t, write())
	result.Metadata.ReplayOfRunSlug = nil
	second := p.Steps[1]
	second.Slug = "unconfirmed"
	p.Steps = append(p.Steps, second)
	require.Error(t, write())
	p.Steps = p.Steps[:2]
	require.Zero(t, attempts)
	require.ErrorIs(t, write(), context.Canceled)
	require.Equal(t, 1, attempts)
	var exists bool
	require.NoError(t, pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM pipeline_runs WHERE project_environment_id=$1 AND run_slug=$2)", f.Enabled, d.RunSlug).Scan(&exists))
	require.False(t, exists)
	require.NoError(t, reader.Discard(ctx))
	d.Reader, err = resume()
	require.NoError(t, err)
	require.Equal(t, uint64(10), d.Reader.End())
	fail = false
	require.NoError(t, write())
	var timeline string
	require.NoError(t, pool.QueryRow(ctx, "SELECT timeline::text FROM pipeline_runs WHERE project_environment_id=$1 AND run_slug=$2 AND status='succeeded'", f.Enabled, d.RunSlug).Scan(&timeline))
	require.NotContains(t, timeline, "private-batch")
	after, err := resume()
	require.NoError(t, err)
	require.Equal(t, uint64(20), after.End())

	// An existing successful run cannot authorize the next batch.
	d.Reader = after
	d.Batch = capture.Batch{End: 30, Data: []byte("different batch")}
	require.Error(t, write())
	require.Equal(t, 2, attempts)
	require.NoError(t, after.Discard(ctx))
	unchanged, err := resume()
	require.NoError(t, err)
	require.Equal(t, uint64(20), unchanged.End())
	require.NoError(t, unchanged.Discard(ctx))
}
