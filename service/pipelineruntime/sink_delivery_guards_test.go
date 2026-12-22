package pipelineruntime

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	filepayload "github.com/Braidplane/braidplane-core/pkg/payload/file"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/payload"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

func TestSinkRejectsAmbiguousOrMissingTargets(t *testing.T) {
	for _, backend := range []model.SinkBackend{model.SinkBackendFTP, model.SinkBackendMongo, model.SinkBackendHTTP, model.SinkBackendS3, model.SinkBackendDB} {
		t.Run(backend.String(), func(t *testing.T) {
			for _, tc := range []struct {
				name   string
				change func(*SinkRuntimeInput)
				detail string
			}{
				{"missing source", func(in *SinkRuntimeInput) { in.SinkDataSourceSlug = "" }, "data_source_slug"},
				{"missing operation", func(in *SinkRuntimeInput) { in.SinkOperationRef = "" }, "operation_ref"},
				{"two operations", func(in *SinkRuntimeInput) { in.SinkOperationInline = map[string]any{"type": "write"} }, "exactly one"},
				{"missing input", func(in *SinkRuntimeInput) { in.SourceResult = nil }, "source result"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					in := sinkEffectTestInput(pipelinespec.SinkIdempotencyClassNaturallyIdempotent)
					in.SinkBackend = backend
					switch backend {
					case model.SinkBackendFTP:
						in.SinkConfig = map[string]any{"path": "exports/orders.csv"}
					case model.SinkBackendS3:
						in.SinkConfig = map[string]any{"key": "orders.csv"}
					}
					tc.change(in)
					runtime := &sinkRuntime{}
					var err error
					// Inspect the S3 preparation error before Execute maps it to a public message.
					if backend == model.SinkBackendS3 {
						err = runtime.executeS3Sink(t.Context(), in)
					} else {
						err = runtime.Execute(t.Context(), in)
					}
					if backend == model.SinkBackendFTP && tc.name == "two operations" {
						require.ErrorIs(t, err, errSinkConfigurationInvalid)
					} else {
						require.ErrorContains(t, err, tc.detail)
					}
					require.Nil(t, in.SinkResult)
				})
			}
		})
	}
}

func TestS3SinkMetadataIsolation(t *testing.T) {
	metadata := map[string]string{"source": "orders"}
	cfg, err := decodeS3SinkConfig(map[string]any{"metadata": metadata})
	require.NoError(t, err)
	metadata["source"] = "changed"
	require.Equal(t, "orders", cfg.Metadata["source"])
	empty, err := decodeS3SinkConfig(nil)
	require.NoError(t, err)
	require.Empty(t, empty.Metadata)
	for _, field := range []string{"key", "bucket", "format", "delimiter", "has_header", "overwrite", "sheet", "range", "content_type", "metadata"} {
		t.Run(field, func(t *testing.T) {
			invalid, err := decodeS3SinkConfig(map[string]any{field: 42})
			require.ErrorIs(t, err, errSinkNotConfigured)
			require.ErrorContains(t, err, "sink.config."+field)
			require.Nil(t, invalid)
		})
	}
	_, err = decodeS3SinkConfig(map[string]any{"metadata": map[string]any{"source": 42}})
	require.ErrorContains(t, err, "sink.config.metadata.source")
}

func TestSinkRejectsIncompletePayloadBeforeEncoding(t *testing.T) {
	metadata := filepayload.NewFilePayloadMetadata("orders.bin", "application/octet-stream", []byte("orders"))
	for _, tc := range []struct {
		name   string
		data   payload.Payload
		detail string
	}{
		{"missing metadata", payload.Payload{Representation: model.ContractRepresentationFile}, "metadata is required"},
		{"missing bytes", payload.Payload{Representation: model.ContractRepresentationFile, File: &metadata}, "bytes are not available"},
		{"short read", payload.Payload{Representation: model.ContractRepresentationFile, File: &metadata, FileBytes: []byte("ord")}, "byte count"},
		{"missing form", payload.Payload{Representation: model.ContractRepresentationMultipartForm}, "payload is empty"},
		{"unknown format", payload.Payload{}, "unsupported sink payload"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			binding, err := sinkEncodedPayloadBinding(&SinkRuntimeInput{SourceResult: stepResultWithPayload(&tc.data)})
			require.ErrorIs(t, err, errSinkNotConfigured)
			require.ErrorContains(t, err, tc.detail)
			require.Nil(t, binding.value)
		})
	}
}

func TestFileSinkClaimAndAcknowledgementFailures(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		effect               pipelinerun.SinkEffect
		output               *result.ExecutionResult
		dispatchErr, markErr error
		writes, marks        int
		outcome              string
	}{
		{"confirmed replay", pipelinerun.SinkEffect{State: pipelinerun.SinkEffectStateSucceeded}, nil, nil, nil, 0, 0, "confirmed"},
		{"unresolved claim", pipelinerun.SinkEffect{State: pipelinerun.SinkEffectStateInProgress}, nil, nil, nil, 0, 0, "unknown"},
		{"lost response", pipelinerun.SinkEffect{Claimed: true}, nil, context.DeadlineExceeded, nil, 1, 0, "unknown"},
		{"missing result", pipelinerun.SinkEffect{Claimed: true}, nil, nil, nil, 1, 0, "unknown"},
		{"provider rejection", pipelinerun.SinkEffect{Claimed: true}, result.NewFTPResult(nil, 0, context.Canceled), nil, nil, 1, 0, "unknown"},
		{"ledger unavailable", pipelinerun.SinkEffect{Claimed: true}, result.NewFTPResult(&result.FileResult{Operation: "write"}, 0, nil), nil, context.DeadlineExceeded, 1, 1, "unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := sinkEffectTestInput(pipelinespec.SinkIdempotencyClassDeduplicatedByLedger)
			in.SinkBackend = model.SinkBackendFTP
			in.SinkConfig = map[string]any{"path": "orders.csv"}
			ledger := &fakeSinkEffectLedger{effect: tc.effect, markErr: tc.markErr}
			writes := 0
			executor := &fakeSinkQueryExecutor{executeFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, model.EventActor, map[string]any, ...queriessvc.ExecuteOption) (*result.ExecutionResult, error) {
				writes++
				return tc.output, tc.dispatchErr
			}}
			err := NewSinkRuntime(executor, ledger).Execute(t.Context(), in)
			if tc.outcome == "confirmed" {
				require.NoError(t, err)
				require.Equal(t, "skip_ledger_succeeded", in.ReplayDecision)
			} else {
				switch {
				case tc.dispatchErr != nil:
					require.ErrorIs(t, err, tc.dispatchErr)
				case tc.markErr != nil:
					require.ErrorIs(t, err, tc.markErr)
				case tc.output != nil:
					require.ErrorIs(t, err, tc.output.Error())
				case tc.writes == 0:
					require.ErrorIs(t, err, errSinkReplayBlocked)
				default:
					require.ErrorContains(t, err, "without a claimed execution result")
				}
			}
			require.Equal(t, tc.outcome, in.DeliveryOutcome)
			require.Equal(t, 1, ledger.beginCalls)
			require.Equal(t, tc.writes, writes)
			require.Equal(t, tc.marks, ledger.markCalls)
		})
	}
}

func TestSinkDispatchAdmissionPrecedesLedgerClaim(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*SinkRuntimeInput)
		detail string
	}{
		{"missing owner", func(in *SinkRuntimeInput) { in.ExclusiveEffectClaim = true; in.RunSlug = "" }, "owning run"},
		{"missing snapshot executor", func(in *SinkRuntimeInput) { in.OperationSnapshot = &contractplan.OperationContent{} }, "immutable operation executor"},
		{"unknown backend", func(in *SinkRuntimeInput) { in.SinkBackend = model.SinkBackendUnknown }, "sink backend is unknown"},
		{"unknown empty policy", func(in *SinkRuntimeInput) { in.EmptyInputPolicy = "ignore" }, "empty_input_policy"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := sinkEffectTestInput(pipelinespec.SinkIdempotencyClassDeduplicatedByLedger)
			tc.change(in)
			ledger := &fakeSinkEffectLedger{}
			err := NewSinkRuntime(&fakeSinkQueryExecutor{}, ledger).Execute(t.Context(), in)
			require.ErrorContains(t, err, tc.detail)
			require.Equal(t, "failed", in.DeliveryOutcome)
			require.Zero(t, ledger.beginCalls)
			require.Zero(t, ledger.markCalls)
		})
	}
}

func TestSinkDispatchMongoRequiresAcknowledgement(t *testing.T) {
	for _, mode := range []string{"no inline executor", "lost response", "missing result"} {
		t.Run(mode, func(t *testing.T) {
			in := sinkEffectTestInput(pipelinespec.SinkIdempotencyClassDeduplicatedByLedger)
			in.SinkBackend = model.SinkBackendMongo
			in.SinkOperationRef = ""
			in.SinkOperationInline = map[string]any{"type": "mongodb", "collection": "orders", "operation": "insert_many"}
			ledger := &fakeSinkEffectLedger{effect: pipelinerun.SinkEffect{Claimed: true, State: pipelinerun.SinkEffectStateInProgress}}
			runtime := &sinkRuntime{effectLedger: ledger, queryExecutor: &fakeSinkQueryExecutor{}}
			if mode != "no inline executor" {
				var dispatchErr error
				if mode == "lost response" {
					dispatchErr = context.DeadlineExceeded
				}
				runtime.queryExecutor = &inlineSinkExecutor{inline: func(context.Context, slug.Slug, slug.Slug, map[string]any, map[string]any) (*result.ExecutionResult, error) {
					// A connector can omit its result even when transport succeeded.
					return nil, dispatchErr
				}}
			}
			err := runtime.Execute(t.Context(), in)
			switch mode {
			case "no inline executor":
				require.ErrorIs(t, err, errSinkNotConfigured)
			case "lost response":
				require.ErrorIs(t, err, context.DeadlineExceeded)
			case "missing result":
				require.ErrorContains(t, err, "empty execution result")
			}
			require.Equal(t, 1, ledger.beginCalls)
			require.Zero(t, ledger.markCalls)
			require.Equal(t, "unknown", in.DeliveryOutcome)
		})
	}
}
