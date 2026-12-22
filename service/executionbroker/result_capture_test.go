package executionbroker

import (
	"context"
	"testing"

	"github.com/Braidplane/braidplane-core/pkg/connector/resultcapture"
	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/stretchr/testify/require"
)

func TestResultWriteWorkerProtocol(t *testing.T) {
	for _, kind := range []string{kindQuery, kindDelegatedPipelineConnector} {
		t.Run(kind, func(t *testing.T) {
			w := &resultcapture.Write{Source: "report", Step: "write", Digest: "digest", Key: "effect", Count: 1, Payload: []byte(`[{"id":1}]`), Check: func(context.Context) error { return nil }, ReconcileOnly: true}
			statement := []byte(`{"type":"postgres","sql":"synthetic"}`)
			request := queriessvc.ConnectorExecutionRequest{SinkExecution: true, DataSourceType: model.DataSourceTypePostgres, DataSourceSlug: "report", StatementJSON: statement}
			request.Limits.MaxResponseBytes = 4096
			require.NoError(t, packResultWrite(&request, w))
			raw, err := marshalRequestPlaintext(kind, request)
			require.NoError(t, err)
			decoded, err := unmarshalConnectorExecutionRequest(raw)
			require.NoError(t, err)
			require.JSONEq(t, "null", string(decoded.StatementJSON))
			require.NotNil(t, decoded.ResultWrite)
			require.Nil(t, decoded.ResultWrite.Check)
			ctx, err := new(Broker).unpackResultWrite(t.Context(), &decoded)
			require.NoError(t, err)
			worker := resultcapture.From(ctx)
			require.NotSame(t, w, worker)
			require.NotNil(t, worker.Check)
			require.JSONEq(t, string(statement), string(decoded.StatementJSON))
			require.True(t, worker.ReconcileOnly)
			require.Equal(t, w.Payload, worker.Payload)
			require.ErrorIs(t, confirmResultWrite(w, encryptedResponse{}), writegate.ErrAcknowledgementUncertain)
			require.ErrorIs(t, confirmResultWrite(w, encryptedResponse{ResultReceipt: "wrong"}), writegate.ErrAcknowledgementUncertain)
			require.False(t, w.Confirmed)
			reply, err := marshalResponsePlaintext(encryptedResponse{ResultReceipt: worker.Digest, ResultReused: true})
			require.NoError(t, err)
			response, err := unmarshalResponsePlaintext(reply, 4096)
			require.NoError(t, err)
			require.NoError(t, confirmResultWrite(w, response))
			require.True(t, w.Confirmed)
			require.True(t, w.Reused)
		})
	}
}
