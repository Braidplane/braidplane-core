package pipelineruntime

import (
	"context"
	"reflect"
	"strings"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	pipelinegraph "github.com/Braidplane/braidplane-core/pkg/pipeline/graph"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres/postgrescapture"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime/internal/capture"
)

// Only the runtime can bind an enrolled source to a specific original run.
// The read must release any idle or failed claim before returning.
type captureSource struct {
	run  postgrescapture.Run
	read func(context.Context, postgrescapture.Run) (result.SQLResult, *capture.Delivery, error)
}

type captureWriter interface {
	PersistCapturedRun(context.Context, slug.Slug, slug.Slug, slug.Slug, *pipelinespec.Pipeline, *pipelinerun.RunResult, capture.Delivery) error
}

// Keep the pending claim local to a single invocation, outside the request,
// step results, observations and worker recovery checkpoints.
type captureAttempt struct {
	writer  captureWriter
	pending *capture.Delivery
}

func (a *captureAttempt) prepare(ctx context.Context, req RunRequest, runSlug string, graph *pipelinegraph.Graph, store pipelinerun.RunStore) error {
	writer, ok := store.(captureWriter)
	c := req.capture
	if !ok || len(req.CompiledPlan) > 0 || c.read == nil || !providercall.HasCheck(ctx) || req.PipelineVersionID <= 0 || req.ReplayOfRunSlug != nil || req.ReplayFromStep != nil ||
		req.Source.AttemptNumber > 1 || req.Source.RootRunSlug.String() != runSlug ||
		len(req.pinnedResults) > 0 || !reflect.DeepEqual(req.Incremental, pipelinerun.IncrementalRunOptions{}) || req.Pipeline.UsesArtifactHandoff() {
		return errCaptureDelivery
	}
	source, ok := graph.Step(c.run.Step)
	if !ok || source.Query == nil || source.Query.OperationType != pipelinespec.OperationTypeSQL || source.Query.Incremental != nil ||
		source.Query.IncludeCSVRecordOrdinal || len(source.Query.Parameters) > 0 || source.Query.OperationRef == "" ||
		c.run != (postgrescapture.Run{Org: req.OrgSlug, Project: req.ProjectSlug, Environment: req.EnvironmentSlug, Pipeline: req.Pipeline.Metadata.Slug, Version: req.PipelineVersionID, Slug: runSlug, Step: source.Slug, Ref: source.Query.DataSourceSlug}) {
		return errCaptureDelivery
	}
	// No other source or independent side effect may run before this read.
	sinks := dependentSinkSteps(graph, c.run.Step)
	if len(sinks) == 0 || len(sinks)+1 != len(req.Pipeline.Steps) {
		return errCaptureDelivery
	}
	for _, name := range sinks {
		step, _ := graph.Step(name)
		// SQL sinks skip empty input by default. A file overwrite could
		// truncate a destination on an idle poll.
		if step.Sink.OperationType != pipelinespec.OperationTypeSQL || sinkIdempotencyClassForStep(step) != pipelinespec.SinkIdempotencyClassNaturallyIdempotent || workerLossSinkRefusal(step) != "" {
			return errCaptureDelivery
		}
		// A fresh run has a different run slug, replay identity and
		// idempotency key. Require a literal SQL operation with no bindings.
		// The operator still owns the SQL's idempotence.
		op := step.Sink.OperationInline
		sql, ok := op["sql"].(string)
		if !ok || strings.TrimSpace(sql) == "" || strings.Contains(sql, "{{") ||
			len(op) != 2 || op["type"] != "postgres" || len(step.Sink.Config) != 0 ||
			step.Sink.OperationRef != "" {
			return errCaptureDelivery
		}
	}
	a.writer = writer
	return nil
}

func checkCaptureDispatch(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return providercall.CheckDispatch(ctx)
}

func (a *captureAttempt) execute(ctx context.Context, c *captureSource) (*result.ExecutionResult, error) {
	if err := checkCaptureDispatch(ctx); err != nil {
		return nil, err
	}
	start := time.Now()
	rows, pending, err := c.read(ctx, c.run)
	a.pending = pending
	if err != nil {
		return nil, err
	}
	// Even an empty initial snapshot carries the slot's consistent
	// point. Later empty polls must leave committed progress alone.
	if rows.RowCount != len(rows.Rows) || pending == nil && rows.RowCount != 0 ||
		pending != nil && rows.RowCount == 0 && pending.Reader.End() != 0 ||
		pending != nil && (pending.RunSlug != c.run.Slug || pending.Step != c.run.Step || pending.Batch.End <= pending.Reader.End() || len(pending.Batch.Data) == 0) {
		return nil, errCaptureDelivery
	}
	if err := checkCaptureDispatch(ctx); err != nil {
		return nil, err
	}
	return result.NewSQLResult("postgres", &rows, time.Since(start).Milliseconds(), nil), nil
}

func (a *captureAttempt) commit(ctx context.Context, req RunRequest, p *pipelinespec.Pipeline, r *pipelinerun.RunResult) error {
	if err := checkCaptureDispatch(ctx); err != nil {
		return err
	}
	if err := a.writer.PersistCapturedRun(ctx, req.OrgSlug, req.ProjectSlug, req.EnvironmentSlug, p, r, *a.pending); err != nil {
		return err
	}
	clear(a.pending.Batch.Data)
	a.pending = nil
	return nil
}

func (a *captureAttempt) discard(ctx context.Context) error {
	if a.pending == nil {
		return nil
	}
	clear(a.pending.Batch.Data)
	return a.pending.Reader.Discard(ctx)
}
