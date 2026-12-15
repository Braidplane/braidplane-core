package pipelineruntime

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/hubspot"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/connector/transportsecurity"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/contractplan"
	"github.com/Braidplane/braidplane-core/pkg/hubspot/crm"
	"github.com/Braidplane/braidplane-core/pkg/model"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

func TestHubSpotCompanyActionDelivery(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		op, method, path, reply string
		status                  int
		uncertain               bool
	}{
		{"archive_company", "DELETE", "companies/22", "", 204, false},
		{"archive_company", "DELETE", "companies/22", "", 404, true},
		{"associate_contact_company", "PUT", "contacts/11/associations/default/companies/22", `{"status":"COMPLETE","results":[{"from":{"id":"11"},"to":{"id":"22"},"associationSpec":{"associationCategory":"HUBSPOT_DEFINED","associationTypeId":279}}]}`, 200, false},
		{"associate_contact_company", "PUT", "contacts/11/associations/default/companies/22", `{"status":"PENDING"}`, 200, true},
	} {
		t.Run(tc.op, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				assert.Equal(t, tc.method, r.Method)
				assert.Equal(t, "/crm/objects/2026-03/"+tc.path, r.URL.Path)
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.reply))
			}))
			defer server.Close()
			client, err := hubspot.New(transportsecurity.WithPlaintext(t.Context()), crm.Config{BaseURL: server.URL, AllowPrivateHosts: true}, hubspot.Credentials{PrivateAppToken: "synthetic"})
			require.NoError(t, err)
			defer func() { require.NoError(t, client.Close()) }()
			executor := &inlineSinkExecutor{inline: func(ctx context.Context, _, _ slug.Slug, operation, values map[string]any) (*result.ExecutionResult, error) {
				raw, err := json.Marshal(operation)
				require.NoError(t, err)
				params := map[string]types.TypedParam{}
				for name, v := range values {
					params[name] = types.TypedParam{Value: v}
				}
				return client.Execute(ctx, raw, params)
			}}
			ledger := &fakeSinkEffectLedger{effect: pipelinerun.SinkEffect{Claimed: true}}
			runtime := NewSinkRuntime(executor, ledger)
			input := sinkEffectTestInput(pipelinespec.SinkIdempotencyClassUnsafe)
			input.SinkOperationRef = ""
			input.SinkBackend = model.SinkBackendHTTP
			input.SinkOperationType = pipelinespec.OperationTypeHubSpot
			input.SinkOperationInline = map[string]any{"type": "hubspot", "object_type": "companies", "operation": tc.op, "rows": "{{input}}"}
			row := map[string]any{"company_id": "22"}
			columns := []string{"company_id"}
			if tc.method == "PUT" {
				row["contact_id"] = "11"
				columns = append(columns, "contact_id")
			}
			input.SourceResult = pipelinerun.NewStepResult(result.NewSQLResult("postgres", &result.SQLResult{RowCount: 1, Rows: []map[string]any{row}, ColumnNames: columns}, 0, nil))
			if tc.uncertain {
				runtime = NewSinkRuntime(companySnapshotExecutor{executor}, ledger)
				input.OperationSnapshot = &contractplan.OperationContent{Data: json.RawMessage(`{"statement":"{}"}`)}
				require.ErrorContains(t, runtime.Execute(t.Context(), input), "pinned HubSpot")
				raw, err := json.Marshal(input.SinkOperationInline)
				require.NoError(t, err)
				data, err := json.Marshal(map[string]string{"statement": string(raw)})
				require.NoError(t, err)
				input.OperationSnapshot.Data = data
			}
			err = runtime.Execute(t.Context(), input)
			if tc.uncertain {
				require.ErrorIs(t, err, writegate.ErrAcknowledgementUncertain)
				require.Zero(t, ledger.markCalls)
				ledger.effect = pipelinerun.SinkEffect{State: pipelinerun.SinkEffectStateInProgress}
				require.Error(t, runtime.Execute(t.Context(), input))
			} else {
				require.NoError(t, err)
				require.Equal(t, 1, ledger.markCalls)
			}
			require.Equal(t, int32(1), calls.Load())
		})
	}
}

type companySnapshotExecutor struct{ *inlineSinkExecutor }

func (e companySnapshotExecutor) ExecuteSnapshot(ctx context.Context, org, source slug.Slug, content contractplan.OperationContent, values map[string]any, _ *pipelinerun.IncrementalCheckpointInput) (*result.ExecutionResult, *pipelinerun.IncrementalCheckpointObservation, error) {
	raw, err := queriessvc.ExtractQueryStatement(content.Data)
	if err != nil {
		return nil, nil, err
	}
	var operation map[string]any
	if err = json.Unmarshal(raw, &operation); err != nil {
		return nil, nil, err
	}
	output, err := e.inline(ctx, org, source, operation, values)
	return output, nil, err
}
