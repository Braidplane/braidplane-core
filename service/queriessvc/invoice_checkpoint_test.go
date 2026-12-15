package queriessvc_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelineruntime "github.com/Braidplane/braidplane-core/pkg/pipeline/runtime"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/stretchr/testify/require"
)

func TestStripeEventWatermark(t *testing.T) {
	t.Parallel()
	for _, scenario := range []string{"older", "empty", "captured", "frozen", "missing seed", "partial", "no permission", "wrong clock", "stale run"} {
		t.Run(scenario, func(t *testing.T) {
			calls := 0
			factory := func(context.Context, model.DataSourceType, []byte, []byte) (connector.Connector, error) {
				fake := testutil.NewFakeSQLConnector()
				fake.ExecuteFn = func(_ context.Context, _ json.RawMessage, params map[string]types.TypedParam) (*result.ExecutionResult, error) {
					calls++
					lower := "2026-05-01T10:55:00Z"
					if scenario == "frozen" {
						lower = "2026-05-01T11:00:00Z"
					}
					require.Equal(t, lower, params["runtime.incremental.lower_bound.value"].Value)
					require.Equal(t, "2026-05-01T12:00:00Z", params["runtime.incremental.upper_bound.value"].Value)
					if scenario == "no permission" {
						return nil, xerror.Forbidden(xerror.DataSource)
					}
					rows := &result.ObjectRowsResult{ObjectType: "invoices", Operation: "invoice_changes", Rows: []map[string]any{}, HasMore: scenario == "partial"}
					if scenario != "empty" {
						rows.RowCount = 1
						rows.Rows = append(rows.Rows, map[string]any{"id": "in_old", "created": int64(100), "deleted": false})
					}
					return result.NewObjectRowsResult("stripe", rows, 1, nil), nil
				}
				return fake, nil
			}
			svc, err := newTestService(&testutil.FakeQueryRepository{}, incrementalDataSourceService(t, "stripe-revenue", model.DataSourceTypeStripe), nil, factory)
			require.NoError(t, err)
			op := map[string]any{"type": "stripe", "operation": "invoice_changes", "object_type": "invoices", "events": map[string]any{"from": "{{runtime.incremental.lower_bound.value}}", "before": "{{runtime.incremental.upper_bound.value}}"}, "max_pages": 3}
			cp := incrementalServiceCheckpointInput()
			cp.Lookup.OperationType = "stripe"
			cp.Lookup.IncrementalField = "event_created"
			cp.Lookup.IncrementalLookback = "5m"
			cp.LowerBound = json.RawMessage(`{"value":"2026-05-01T11:00:00Z"}`)
			cp.UpperBound = nil
			now := time.Date(2026, 5, 1, 12, 0, 0, 500000000, time.UTC)
			switch scenario {
			case "frozen":
				now = now.Add(time.Hour)
				cp.UpperBound = json.RawMessage(`{"value":"2026-05-01T12:00:00Z"}`)
				cp.Window = &pipelinerun.IncrementalSourceWindow{LowerBound: cp.LowerBound, UpperBound: cp.UpperBound}
			case "wrong clock":
				delete(op, "events")
				op["operation"] = "list"
				op["created"] = map[string]any{"from": "{{runtime.incremental.lower_bound.value}}", "before": "{{runtime.incremental.upper_bound.value}}"}
			case "missing seed":
				cp.LowerBound = nil
			case "stale run":
				now = now.Add(-time.Hour)
			}
			ctx := pipelineruntime.WithExecutionContext(t.Context(), pipelineruntime.ExecutionContext{At: now})
			var observation *pipelinerun.IncrementalCheckpointObservation
			if scenario == "captured" {
				raw, marshalErr := json.Marshal(op)
				require.NoError(t, marshalErr)
				data, marshalErr := json.Marshal(map[string]string{"statement": string(raw)})
				require.NoError(t, marshalErr)
				_, observation, err = svc.ExecuteSnapshot(ctx, "acme", "stripe-revenue", contractplan.OperationContent{Data: data}, nil, cp)
			} else {
				_, observation, err = svc.ExecuteInlineIncremental(ctx, "acme", "stripe-revenue", op, nil, cp)
			}
			switch scenario {
			case "wrong clock", "missing seed", "stale run":
				require.Zero(t, calls)
				require.Error(t, err)
				require.Nil(t, observation)
			case "partial", "no permission":
				require.Equal(t, 1, calls)
				require.Error(t, err)
				require.Nil(t, observation)
			default:
				require.NoError(t, err)
				require.Equal(t, 1, calls)
				require.NotNil(t, observation)
				require.JSONEq(t, `{"value":"2026-05-01T12:00:00Z"}`, string(observation.ObservedUpperBound))
				require.JSONEq(t, `{"value":"2026-05-01T11:00:00Z"}`, string(cp.LowerBound))
			}
		})
	}
}
