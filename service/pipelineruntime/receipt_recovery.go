package pipelineruntime

import (
	"context"

	pg "github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/deploymentplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/postgresreceipt"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

// ReceiptRecovery must verify all prior claims before returning a dispatcher.
// The runner still owns ordering, input checks, fail-fast and terminal history.
type ReceiptRecovery interface {
	Pin(context.Context, *run.ReplayCheckpoint) error
	Start(context.Context, *run.ReplayCheckpoint, []run.ReceiptStep) (SinkRuntime, error)
	Prepare(context.Context, *run.ReplayCheckpoint, string, []run.ReceiptStep) (SinkRuntime, error)
}

func WithReceiptRecovery(recovery ReceiptRecovery) RunnerOption {
	return func(r *Runner) { r.receiptRecovery = recovery }
}

func (r *Runner) receiptRoot(ctx context.Context, req ReplayRequest, c *run.ReplayCheckpoint, t *run.RunTimeline, root string) (*run.ReplayCheckpoint, error) {
	if !req.recovering || r.receiptRecovery == nil || !providercall.HasCheck(ctx) {
		return nil, postgresreceipt.ErrDisabled
	}
	if c.PostgresReceipts == nil || c.PostgresReceipts.Origin.Version != req.PipelineVersionID || c.PostgresReceipts.Origin.Root != root ||
		c.RunSlug != req.SourceRunSlug || c.OrgSlug != req.OrgSlug || c.ProjectSlug != req.ProjectSlug || c.EnvironmentSlug != req.EnvironmentSlug ||
		t.RunSlug != req.SourceRunSlug || t.PipelineSlug != c.Pipeline.Metadata.Slug || t.Status != "failed" || t.Failure == nil ||
		(t.Failure.Side != failureSideSink && t.Failure.ReasonCode != run.FailureReasonCodeWorkerOwnershipLost) ||
		t.DeploymentResolutionDigest != c.DeploymentResolutionDigest || t.CompiledPlanDigest != c.CompiledPlanDigest ||
		req.FromStep != "" || req.BackfillSeriesSlug != "" || req.TimeSeries != nil {
		return nil, ErrReplayUnsafe
	}
	if root == req.ReplayRunSlug {
		return nil, ErrReplayUnsafe
	}
	if root != c.RunSlug {
		original, err := r.store.GetCheckpoint(ctx, req.OrgSlug, req.ProjectSlug, req.EnvironmentSlug, root)
		if xerror.Is(err, run.ErrReplayCheckpointNotFound) {
			return nil, ErrReplayRunNotFound.With(err).WithPublicDetail("Original repair inputs are unavailable or expired. Reconcile destination writes before starting a new run, which reads sources again.")
		}
		if err != nil {
			return nil, err
		}
		if original == nil || original.RunSlug != root || original.OrgSlug != req.OrgSlug || original.ProjectSlug != req.ProjectSlug || original.EnvironmentSlug != req.EnvironmentSlug || original.PostgresReceipts == nil || original.PostgresReceipts.Origin != c.PostgresReceipts.Origin || original.DeploymentResolutionDigest != c.DeploymentResolutionDigest || original.Pipeline == nil {
			return nil, ErrReplayUnsafe
		}
		c = original
	}
	plan, err := deploymentplan.Read(c.DeploymentPlan, c.DeploymentResolutionDigest)
	if err != nil || !postgresreceipt.Enabled(plan.Pipeline) || !plan.Matches(c.OrgSlug, c.ProjectSlug, c.EnvironmentSlug, t.PipelineSlug) {
		return nil, ErrReplayUnsafe
	}
	for _, step := range plan.Pipeline.Steps {
		if step.Sink == nil && (c.Results[step.Slug] == nil || !c.Results[step.Slug].IsSuccess()) {
			return nil, ErrReplayUnsafe
		}
	}
	return c, nil
}

func (r *Runner) prepareReceipts(ctx context.Context, c *run.ReplayCheckpoint, attempt string, report []run.ReceiptStep) (SinkRuntime, error) {
	if err := providercall.Check(ctx); err != nil {
		return nil, err
	}
	for _, step := range c.Pipeline.Steps {
		if step.Sink == nil {
			continue
		}
		s := step.Sink
		if s.PostgresReceipt == nil || s.Input == nil || !s.IdempotencyClass.IsReplaySafe() {
			return nil, ErrReplayUnsafe
		}
		source := c.Results[s.Input.FromStep]
		input, ok := source.Payload()
		if !ok || input.RowCount == 0 && s.EmptyInputPolicy == "reject" || run.ValidateSinkInputContract(source, s.InputContract) != nil {
			return nil, ErrReplayUnsafe
		}
		ds, err := r.dataSourceService.FindBySlug(ctx, c.OrgSlug, s.DataSourceSlug)
		if err != nil {
			return nil, err
		}
		if ds == nil || ds.Type != model.DataSourceTypePostgres || !ds.IsActive || ds.ReadOnly || ds.Slug != s.DataSourceSlug {
			return nil, ErrReplayUnsafe
		}
	}
	if attempt == c.RunSlug {
		return r.receiptRecovery.Start(ctx, c, report)
	}
	return r.receiptRecovery.Prepare(ctx, c, attempt, report)
}

// Preserve fail-fast ordering. The first claim needs the complete checkpoint.
func receiptInputsFirst(steps []spec.Step) bool {
	seenSink := false
	for _, step := range steps {
		if step.Sink != nil {
			seenSink = true
		} else if seenSink {
			return false
		}
	}
	return true
}

func recordReceiptOutcome(report []run.ReceiptStep, step slug.Slug, input *SinkRuntimeInput, err error) string {
	// Preflight can refuse a different sibling before this step executes.
	if err != nil && (input == nil || input.DeliveryOutcome == "") {
		for _, evidence := range report {
			if evidence.Refusal != "" {
				return evidence.Guidance()
			}
		}
	}
	var typed *xerror.Error
	denied := xerror.As(err, &typed) && typed.Kind() == xerror.KindForbidden
	for i := range report {
		s := &report[i]
		if s.Step != step {
			continue
		}
		s.Refusal = ""
		switch sinkDeliveryOutcome(input) {
		case "confirmed", "no_op":
			s.State = input.DeliveryOutcome
		case "unknown":
			s.State = "verification_available"
		default:
			if s.State == "unvisited" {
				s.State = "failed"
			}
		}
		if xerror.Is(err, pg.ErrReceiptConflict) {
			s.Refusal = "drift"
			s.State = "blocked"
		}
		if denied {
			s.Refusal = "denied"
			s.State = "blocked"
		}
		return s.Guidance()
	}
	return (run.ReceiptStep{}).Guidance()
}
