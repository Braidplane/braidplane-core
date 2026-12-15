package queriessvc

import (
	"context"
	"encoding/json"
	"time"

	"github.com/Braidplane/braidplane-core/connector/stripe"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelineruntime "github.com/Braidplane/braidplane-core/pkg/pipeline/runtime"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func invoiceEventsCheckpoint(cp *pipelinerun.IncrementalCheckpointInput) bool {
	return cp != nil && cp.Lookup.OperationType == pipelinespec.OperationTypeStripe && cp.Lookup.CheckpointKind == "watermark" && cp.Lookup.IncrementalField == "event_created"
}

func invoiceEventBound(raw json.RawMessage) (time.Time, bool) {
	var envelope map[string]string
	if json.Unmarshal(raw, &envelope) != nil || len(envelope) != 1 {
		return time.Time{}, false
	}
	t, ok := stripe.InvoiceCreationTime(envelope["value"])
	return t.UTC(), ok
}

// The event clock is independent of invoice creation. Never derive progress
// from the created field of a refreshed invoice, even in a non-empty batch.
func bindInvoiceEvents(ctx context.Context, prepared *preparedExecution, cp *pipelinerun.IncrementalCheckpointInput) (*pipelinerun.IncrementalCheckpointInput, error) {
	if !invoiceEventsCheckpoint(cp) {
		return cp, nil
	}
	invalid := xerror.SourceQueryInvalid().WithPublicDetail("Use invoice_changes with a seeded event_created watermark and a positive whole-second lookback. The run must start after the previous cutoff.")
	lower, ok := invoiceEventBound(cp.LowerBound)
	overlap, err := time.ParseDuration(cp.Lookup.IncrementalLookback)
	if !ok || cp.Lookup.OperationRef != "" || err != nil || overlap <= 0 || overlap%time.Second != 0 || overlap >= 30*24*time.Hour {
		return nil, invalid
	}
	var upper time.Time
	if cp.Window != nil {
		upper, ok = invoiceEventBound(cp.UpperBound)
		if !ok || !lower.Before(upper) {
			return nil, invalid
		}
	} else {
		snapshot, pinned := pipelineruntime.ExecutionContextFrom(ctx)
		upper = snapshot.At.UTC().Truncate(time.Second)
		if !pinned || len(cp.UpperBound) > 0 || !lower.Before(upper) {
			return nil, invalid
		}
		lower = lower.Add(-overlap)
	}
	bound := *cp
	bound.LowerBound, err = json.Marshal(map[string]string{"value": lower.Format(time.RFC3339)})
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	bound.UpperBound, err = json.Marshal(map[string]string{"value": upper.Format(time.RFC3339)})
	if err != nil {
		return nil, xerror.Unexpected().With(err)
	}
	prepared.invoiceEventWindow = &bound
	return &bound, nil
}
