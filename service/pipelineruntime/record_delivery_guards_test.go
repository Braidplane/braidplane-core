package pipelineruntime

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func recordDeliveryBatch(rows int) *SinkRuntimeInput {
	in := sinkEffectTestInput(pipelinespec.SinkIdempotencyClassDeduplicatedByLedger)
	in.SinkBackend, in.SinkOperationType, in.SinkOperationRef = model.SinkBackendHTTP, "http", ""
	in.SinkOperationInline = map[string]any{"method": "PATCH", "path": "/items/{{runtime.sink.record_id}}", "body": "{{input}}"}
	in.SinkConfig = map[string]any{"record_updates": map[string]any{"identity_field": "cursor", "readback": map[string]any{"identity_field": "key"}, "fields": map[string]any{"updated_at": "lastSync"}, "max_records": 2}}
	in.SourceResult = pipelinerun.NewStepResult(successfulSQLResult(rows))
	return in
}

func TestRecordDeliveryPreflightIsAtomic(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*SinkRuntimeInput)
		detail string
	}{
		{"invalid settings", func(in *SinkRuntimeInput) { in.SinkConfig["record_updates"] = true }, "record_updates"},
		{"unsafe replay", func(in *SinkRuntimeInput) { in.IdempotencyClass = pipelinespec.SinkIdempotencyClassUnsafe }, "deduplicated_by_ledger"},
		{"saved operation", func(in *SinkRuntimeInput) { in.SinkOperationRef = "saved" }, "inline HTTP"},
		{"document input", func(in *SinkRuntimeInput) {
			in.SourceResult = stepResultWithPayload(&payload.Payload{Representation: model.ContractRepresentationJSON, Document: []byte("{}")})
		}, "require rows"},
		{"escaped second record", func(in *SinkRuntimeInput) {
			data, _ := in.SourceResult.Payload()
			data.Rows[1]["updated_at"] = strings.Repeat("\n", maxRecordUpdateBytes/2)
		}, "batch exceeds byte limit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := recordDeliveryBatch(2)
			tc.change(in)
			ledger := &fakeSinkEffectLedger{}
			err := NewSinkRuntime(&fakeSinkQueryExecutor{}, ledger).Execute(t.Context(), in)
			require.ErrorContains(t, err, tc.detail)
			require.Equal(t, "failed", in.DeliveryOutcome)
			require.Zero(t, ledger.beginCalls)
			require.Zero(t, ledger.markCalls)
		})
	}
	empty := recordDeliveryBatch(0)
	ledger := &fakeSinkEffectLedger{}
	require.NoError(t, NewSinkRuntime(&fakeSinkQueryExecutor{}, ledger).Execute(t.Context(), empty))
	require.Equal(t, "no_op", empty.DeliveryOutcome)
	require.Zero(t, ledger.beginCalls)
	require.Zero(t, ledger.markCalls)
}

func TestRecordDeliveryUnconfirmedEffectsStayPending(t *testing.T) {
	for _, mode := range []string{"no ledger", "missing inline executor", "cancel during write", "readback mismatch", "missing record", "mark failed"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			in := recordDeliveryBatch(2)
			ledger := &fakeSinkEffectLedger{effect: pipelinerun.SinkEffect{Claimed: true, State: pipelinerun.SinkEffectStateInProgress}}
			calls := 0
			executor := &inlineSinkExecutor{inline: func(context.Context, slug.Slug, slug.Slug, map[string]any, map[string]any) (*result.ExecutionResult, error) {
				calls++
				if mode == "cancel during write" {
					cancel()
					return nil, context.Canceled
				}
				if mode == "missing record" {
					return result.NewHTTPResult(&result.HTTPResult{StatusCode: http.StatusNotFound}, 0, nil), nil
				}
				if mode == "readback mismatch" {
					return result.NewHTTPResult(&result.HTTPResult{StatusCode: http.StatusConflict}, 0, nil), nil
				}
				return result.NewHTTPResult(&result.HTTPResult{StatusCode: http.StatusOK}, 0, nil), nil
			}}
			runtime := &sinkRuntime{queryExecutor: executor, effectLedger: ledger}
			switch mode {
			case "no ledger":
				runtime.effectLedger = nil
			case "missing inline executor":
				runtime.queryExecutor = &fakeSinkQueryExecutor{}
			case "readback mismatch", "missing record":
				ledger.effect.Claimed = false
			case "mark failed":
				ledger.markErr = context.DeadlineExceeded
			}
			err := runtime.Execute(ctx, in)
			require.Equal(t, "unknown", in.DeliveryOutcome)
			switch mode {
			case "no ledger", "missing inline executor":
				require.ErrorIs(t, err, errSinkNotConfigured)
				require.Zero(t, calls)
			case "cancel during write":
				require.ErrorIs(t, err, context.Canceled)
				require.Equal(t, 1, calls)
			case "readback mismatch", "missing record":
				if mode == "missing record" {
					require.ErrorIs(t, err, xerror.HTTPAcknowledgementUncertain())
				} else {
					require.ErrorIs(t, err, writegate.ErrOutcomeUnknown)
				}
				require.Equal(t, "reconcile_provider_effect", in.ReplayDecision)
				require.Equal(t, 1, calls)
			case "mark failed":
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.Equal(t, 1, calls)
				require.Equal(t, 1, ledger.markCalls)
				return
			}
			require.Zero(t, ledger.markCalls)
		})
	}
}

func TestRecordDeliveryAcceptedSecondWritePreservesFirstConfirmation(t *testing.T) {
	ledger := &recoveryLedger{effects: map[string]pipelinerun.SinkEffectState{}}
	var writes []string
	executor := &inlineSinkExecutor{inline: func(ctx context.Context, _, _ slug.Slug, _, _ map[string]any) (*result.ExecutionResult, error) {
		update := sinkbinding.HTTPRecordUpdateFrom(ctx)
		require.NotNil(t, update)
		require.False(t, update.Reconcile)
		writes = append(writes, update.RecordID)
		status := http.StatusOK
		if update.RecordID == "cursor-2" {
			status = http.StatusAccepted
		}
		return result.NewHTTPResult(&result.HTTPResult{StatusCode: status}, 0, nil), nil
	}}
	in := recordDeliveryBatch(2)
	err := NewSinkRuntime(executor, ledger).Execute(t.Context(), in)
	require.ErrorIs(t, err, xerror.HTTPAcknowledgementUncertain())
	require.Equal(t, "unknown", in.DeliveryOutcome)
	require.Equal(t, []string{"cursor-1", "cursor-2"}, writes)
	require.Len(t, ledger.attempts, 2)
	require.NotEqual(t, ledger.attempts[0].IdempotencyKey, ledger.attempts[1].IdempotencyKey)
	require.Equal(t, map[string]pipelinerun.SinkEffectState{
		"acme/default/prod/" + ledger.attempts[0].IdempotencyKey: pipelinerun.SinkEffectStateSucceeded,
		"acme/default/prod/" + ledger.attempts[1].IdempotencyKey: pipelinerun.SinkEffectStateInProgress,
	}, ledger.effects)
}
