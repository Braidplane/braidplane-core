package executionbroker

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/mongo"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

func TestMongoCaptureWorker(t *testing.T) {
	t.Parallel()
	window := mongo.CaptureWindow{Lower: "previous", Upper: "retained"}
	request := queriessvc.ConnectorExecutionRequest{DataSourceType: model.DataSourceTypeMongoDB, StatementJSON: json.RawMessage(`{"type":"mongodb","operation":"collection_changes","collection":"items"}`), MongoCapture: &window}
	raw, err := marshalRequestPlaintext(kindQuery, request)
	require.NoError(t, err)
	decoded, err := unmarshalConnectorExecutionRequest(raw)
	require.NoError(t, err)
	ctx, err := bindSourceCheckpoint(t.Context(), decoded)
	require.NoError(t, err)
	require.Equal(t, &window, mongo.CaptureWindowFromContext(ctx))
	decoded.SinkExecution = true
	_, err = bindSourceCheckpoint(t.Context(), decoded)
	require.Error(t, err)
	decoded.SinkExecution = false
	decoded.GitBranchCursor = new(string)
	_, err = bindSourceCheckpoint(t.Context(), decoded)
	require.Error(t, err)
	decoded.GitBranchCursor = nil
	decoded.WorkspaceVersion = new(string)
	_, err = bindSourceCheckpoint(t.Context(), decoded)
	require.Error(t, err)
	decoded.WorkspaceVersion = nil
	decoded.QueuedSource = &queriessvc.QueuedConnectorSource{JobID: 1}
	_, err = bindSourceCheckpoint(t.Context(), decoded)
	require.Error(t, err)
	out := result.NewMongoDBResult(&result.MongoDBResult{
		OperationType: mongo.CollectionChangesOperation,
		ChangeCursor:  "hidden-position",
		Documents:     []map[string]any{},
		DocumentCount: new(int),
	}, 0, nil)
	raw, err = marshalResponsePlaintext(encryptedResponse{Result: out, resultRuntimeMaxBytes: 4096})
	require.NoError(t, err)
	restored, err := unmarshalResponsePlaintext(raw, 4096)
	require.NoError(t, err)
	data, ok := restored.Result.MongoDB()
	require.True(t, ok)
	require.Equal(t, "hidden-position", data.ChangeCursor)
	require.Equal(t, []map[string]any{}, data.Documents)
	require.Equal(t, new(int), data.DocumentCount)
	public, err := json.Marshal(restored.Result)
	require.NoError(t, err)
	require.NotContains(t, string(public), "hidden-position")
	_, err = unmarshalResponsePlaintext(raw, 1)
	require.Error(t, err)
}
