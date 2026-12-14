package pipelineruntime

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Braidplane/braidplane-core/connector/s3"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/sinkbinding"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// This executor keeps real S3 decoding and serialization in the adapter.
type s3DispatchExecutor struct {
	connector *s3.Connector
	operation map[string]any
}

func (e s3DispatchExecutor) Execute(ctx context.Context, org, source, _ slug.Slug, _ model.EventActor, values map[string]any, _ ...queriessvc.ExecuteOption) (*result.ExecutionResult, error) {
	return e.ExecuteInline(ctx, org, source, e.operation, values)
}

func (e s3DispatchExecutor) ExecuteInline(ctx context.Context, _, _ slug.Slug, operation, values map[string]any) (*result.ExecutionResult, error) {
	raw, err := json.Marshal(operation)
	if err != nil {
		return nil, xerror.InvalidInput(xerror.Query).With(err)
	}
	params := make(map[string]types.TypedParam, len(values))
	for key, value := range values {
		params[key] = types.TypedParam{Value: value}
	}
	output, err := e.connector.Execute(sinkbinding.WithSinkExecution(ctx), raw, params)
	if err != nil {
		return nil, err
	}
	if output.Error() != nil {
		return nil, queriessvc.ErrQueryExecutionFailed.With(output.Error())
	}
	return output, nil
}

func TestS3PreparationAndDispatchLedger(t *testing.T) {
	for _, inline := range []bool{false, true} {
		for _, mode := range []string{"malformed", "serialization", "unsupported_create", "overwrite_conflict", "valid", "provider_failure", "completed"} {
			t.Run(mode+map[bool]string{false: "_saved", true: "_inline"}[inline], func(t *testing.T) {
				ledger := &fakeSinkEffectLedger{effect: pipelinerun.SinkEffect{Claimed: true, State: pipelinerun.SinkEffectStateInProgress}}
				if mode == "completed" {
					ledger.effect = pipelinerun.SinkEffect{State: pipelinerun.SinkEffectStateSucceeded}
				}
				requests := 0
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					requests++
					assert.Equal(t, 1, ledger.beginCalls, "the durable claim must precede provider dispatch")
					if mode == "provider_failure" {
						w.WriteHeader(http.StatusForbidden)
						return
					}
					w.WriteHeader(http.StatusOK)
				}))
				defer server.Close()
				ctx := transportsecurity.WithPlaintext(t.Context())
				connector, err := s3.New(ctx, s3.Config{Region: "test-region", Bucket: "fixtures", Endpoint: server.URL, ForcePathStyle: true, AllowPrivateHosts: true}, s3.Credentials{AccessKeyID: "fixture-key", SecretAccessKey: "fixture-secret"})
				require.NoError(t, err)
				defer func() { require.NoError(t, connector.Close()) }()
				operation := map[string]any{"operation": "write", "key": "out.json", "format": "json"}
				if mode == "unsupported_create" {
					operation["overwrite"] = false
				}
				if mode == "malformed" {
					operation["key"] = 42
					operation["metadata"] = map[string]any{"private-name": 42}
				}
				if mode == "serialization" {
					operation["format"] = "csv"
					operation["delimiter"] = "||"
				}
				input := sinkEffectTestInput(pipelinespec.SinkIdempotencyClassDeduplicatedByLedger)
				input.SinkBackend = model.SinkBackendS3
				input.SinkConfig = map[string]any{"key": "out.json"}
				if mode == "overwrite_conflict" {
					operation["overwrite"] = true
					input.SinkConfig["overwrite"] = false
				}
				if inline {
					input.SinkOperationRef = ""
					input.SinkOperationInline = operation
				}
				runtime := NewSinkRuntime(s3DispatchExecutor{connector: connector, operation: operation}, ledger)
				err = runtime.Execute(ctx, input)
				switch mode {
				case "malformed", "serialization", "unsupported_create":
					require.ErrorIs(t, err, errSinkConfigurationInvalid)
					require.Zero(t, requests)
					require.Zero(t, ledger.beginCalls)
					require.Zero(t, ledger.markCalls)
					require.Equal(t, "failed", input.DeliveryOutcome)
					require.Empty(t, input.ReplayDecision)
					require.Contains(t, xerror.PublicDetail(err), "before provider dispatch")
					require.NotContains(t, xerror.PublicDetail(err), "private-")
				case "overwrite_conflict":
					require.ErrorIs(t, err, errSinkConfigurationInvalid)
					require.Equal(t, "Use the same overwrite value in the S3 operation and sink.config.overwrite.", xerror.PublicDetail(err))
					require.Zero(t, requests)
					require.Zero(t, ledger.beginCalls)
					require.Equal(t, "failed", input.DeliveryOutcome)
				case "valid":
					require.NoError(t, err)
					require.Equal(t, 1, requests)
					require.Equal(t, 1, ledger.markCalls)
					require.Equal(t, "confirmed", input.DeliveryOutcome)
				case "provider_failure":
					require.Error(t, err)
					require.NotErrorIs(t, err, errSinkConfigurationInvalid)
					require.Equal(t, 1, requests)
					require.Zero(t, ledger.markCalls)
					require.Equal(t, "unknown", input.DeliveryOutcome)
					ledger.effect.Claimed = false
					err = runtime.Execute(ctx, input)
					require.ErrorIs(t, err, errSinkReplayBlocked)
					require.Equal(t, 1, requests, "unknown effects must not be redelivered")
				case "completed":
					require.NoError(t, err)
					require.Zero(t, requests)
					require.Zero(t, ledger.markCalls)
					require.Nil(t, input.SinkResult)
					require.Equal(t, "skip_ledger_succeeded", input.ReplayDecision)
					require.Equal(t, "confirmed", input.DeliveryOutcome)
				}
			})
		}
	}
}

func TestUnconfirmedS3OverwriteGuidance(t *testing.T) {
	for _, tc := range []struct {
		name      string
		class     pipelinespec.SinkIdempotencyClass
		overwrite bool
		wantCheck bool
	}{
		{"deterministic overwrite", pipelinespec.SinkIdempotencyClassNaturallyIdempotent, true, true},
		{"create only", pipelinespec.SinkIdempotencyClassNaturallyIdempotent, false, false},
		{"unsafe overwrite", pipelinespec.SinkIdempotencyClassUnsafe, true, false},
		{"ledger only", pipelinespec.SinkIdempotencyClassDeduplicatedByLedger, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := progressTestRequest(t)
			sink := req.Pipeline.Steps[1].Sink
			sink.OperationType = "s3"
			sink.IdempotencyClass = tc.class
			sink.Config = map[string]any{"key": "catalog.json", "format": "json", "overwrite": tc.overwrite}
			runner := progressTestRunner(t, &fakeRunStore{}, &fakeSinkRuntime{executeFn: func(_ context.Context, input *SinkRuntimeInput) error {
				input.EffectState = pipelinerun.SinkEffectStateInProgress
				return writegate.ErrAcknowledgementUncertain
			}})
			run, err := runner.Run(t.Context(), req)
			require.ErrorIs(t, err, writegate.ErrAcknowledgementUncertain)
			require.Equal(t, "blocked", run.Metadata.Incremental.ReplaySafetyStatus)
			failure := run.Timeline.Failure
			require.True(t, failure.AutomaticRetryProhibited)
			require.Contains(t, failure.ActionHint, "Automatic retry is disabled.")
			if tc.wantCheck {
				require.Contains(t, failure.ActionHint, "without another upload")
			} else {
				require.Contains(t, failure.ActionHint, "cannot confirm this upload")
			}
		})
	}
}
