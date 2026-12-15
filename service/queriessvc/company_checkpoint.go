package queriessvc

import (
	"context"
	"encoding/json"
	"time"

	"github.com/Braidplane/braidplane-core/connector/hubspot"
	"github.com/Braidplane/braidplane-core/pkg/hubspot/crm"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelineruntime "github.com/Braidplane/braidplane-core/pkg/pipeline/runtime"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func companyWatermark(cp *pipelinerun.IncrementalCheckpointInput) bool {
	return cp != nil && cp.Lookup.OperationType == pipelinespec.OperationTypeHubSpot && cp.Lookup.CheckpointKind == "watermark"
}

func companyBound(raw json.RawMessage) (time.Time, bool) {
	var envelope map[string]string
	if json.Unmarshal(raw, &envelope) != nil || len(envelope) != 1 {
		return time.Time{}, false
	}
	return hubspot.CompanyTime(envelope["value"])
}

// Bind the same window for dispatch and observation. Keep the runner's original
// checkpoint untouched: it identifies the predecessor for conditional commit.
func bindCompanyWindow(ctx context.Context, prepared *preparedExecution, cp *pipelinerun.IncrementalCheckpointInput) (*pipelinerun.IncrementalCheckpointInput, error) {
	if !companyWatermark(cp) {
		return cp, nil
	}
	invalid := xerror.SourceQueryInvalid().WithPublicDetail("Use an inline company_changes query with modified_from, a positive millisecond lookback and an increasing modification window.")
	var fields map[string]any
	if cp.Lookup.OperationRef != "" || cp.Lookup.IncrementalField != crm.CompanyModifiedField || json.Unmarshal(prepared.statementJSON, &fields) != nil || fields["operation"] != hubspot.CompanyChanges || fields["object_type"] != "companies" {
		return nil, invalid
	}
	if _, exists := fields["modified_before"]; exists {
		return nil, invalid
	}
	initial, _ := fields["modified_from"].(string)
	from, ok := hubspot.CompanyTime(initial)
	overlap, err := time.ParseDuration(cp.Lookup.IncrementalLookback)
	if !ok || err != nil || overlap <= 0 || overlap%time.Millisecond != 0 {
		return nil, invalid
	}
	var before time.Time
	if cp.Window != nil {
		// A retained recovery window already includes the original overlap.
		from, ok = companyBound(cp.LowerBound)
		if !ok {
			return nil, invalid
		}
		before, ok = companyBound(cp.UpperBound)
		if !ok {
			return nil, invalid
		}
	} else {
		snapshot, pinned := pipelineruntime.ExecutionContextFrom(ctx)
		if !pinned || len(cp.UpperBound) != 0 {
			return nil, invalid
		}
		before = snapshot.At.UTC().Truncate(time.Millisecond)
		if len(cp.LowerBound) > 0 || cp.CurrentCheckpoint != nil {
			previous, valid := companyBound(cp.LowerBound)
			if !valid || !previous.Before(before) {
				return nil, invalid
			}
			if shifted := previous.Add(-overlap); shifted.After(from) {
				from = shifted
			}
		}
	}
	if !from.Before(before) {
		return nil, invalid
	}
	fields["modified_from"] = from.Format(time.RFC3339Nano)
	fields["modified_before"] = before.Format(time.RFC3339Nano)
	statement, err := json.Marshal(fields)
	if err != nil {
		return nil, invalid
	}
	bound := *cp
	bound.LowerBound, err = json.Marshal(map[string]any{"value": fields["modified_from"]})
	if err != nil {
		return nil, err
	}
	bound.UpperBound, err = json.Marshal(map[string]any{"value": fields["modified_before"]})
	if err != nil {
		return nil, err
	}
	prepared.statementJSON = statement
	return &bound, nil
}
