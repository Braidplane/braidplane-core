package validate

import (
	"testing"

	"github.com/Braidplane/braidplane-core/pkg/model"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/stretchr/testify/require"
)

func TestStripeEventQueryContract(t *testing.T) {
	t.Parallel()
	kind := model.IncrementalCheckpointKindWatermark
	events := map[string]any{"from": "{{runtime.incremental.lower_bound.value}}", "before": "{{runtime.incremental.upper_bound.value}}"}
	q := &pipelinespec.QueryRef{OperationType: "stripe", OperationInline: map[string]any{"object_type": "invoices", "operation": "invoice_changes", "events": events, "max_pages": 3}, Incremental: &pipelinespec.IncrementalSourceContract{CheckpointKind: &kind, Field: "event_created", LookbackWindow: "5m"}}
	require.NoError(t, validateIncrementalSourceContract(q))
	for _, lookback := range []string{"", "0s", "1ms", "720h"} {
		q.Incremental.LookbackWindow = lookback
		require.Error(t, validateIncrementalSourceContract(q))
	}
	q.Incremental.LookbackWindow = "1s"
	events["from"] = "2026-05-01T10:00:00Z"
	require.Error(t, validateIncrementalSourceContract(q))
	q.OperationInline = nil
	q.OperationRef = "read-invoices"
	require.Error(t, validateIncrementalSourceContract(q))
}
