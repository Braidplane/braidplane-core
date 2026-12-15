package executionbroker

import (
	"encoding/json"
	"testing"

	"github.com/Braidplane/braidplane-core/connector/googleworkspace"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/stretchr/testify/require"
)

func TestWorkspaceVersionWorkerRequest(t *testing.T) {
	t.Parallel()
	require.Nil(t, googleworkspace.FileVersion(t.Context()))
	for _, bound := range []string{"", "synthetic:1"} {
		ctx := googleworkspace.WithFileVersion(t.Context(), bound)
		request := queriessvc.ConnectorExecutionRequest{DataSourceType: model.DataSourceTypeGoogleWorkspace, StatementJSON: json.RawMessage(`{"type":"google_workspace","resource":"file","operation":"read","file_id":"orders","format":"csv"}`), WorkspaceVersion: googleworkspace.FileVersion(ctx)}
		raw, err := marshalRequestPlaintext(kindQuery, request)
		require.NoError(t, err)
		decoded, err := unmarshalConnectorExecutionRequest(raw)
		require.NoError(t, err)
		worker, err := bindSourceCheckpoint(t.Context(), decoded)
		require.NoError(t, err)
		require.Equal(t, &bound, googleworkspace.FileVersion(worker))
		decoded.SinkExecution = true
		_, err = bindSourceCheckpoint(t.Context(), decoded)
		require.Error(t, err)
	}
}

func TestWorkspaceVersionAcrossWorkerResponse(t *testing.T) {
	t.Parallel()
	for _, out := range []*result.ExecutionResult{
		result.NewWorkspaceFileResult(&result.FileResult{Operation: "read"}, 0, nil),
		result.NewObjectRowsResult("google_workspace", &result.ObjectRowsResult{Operation: "read"}, 0, nil),
	} {
		out.SourceCursor = "synthetic:1"
		raw, err := marshalResponsePlaintext(encryptedResponse{Result: out, resultRuntimeMaxBytes: 4096})
		require.NoError(t, err)
		restored, err := unmarshalResponsePlaintext(raw, 4096)
		require.NoError(t, err)
		require.Equal(t, out.SourceCursor, restored.Result.SourceCursor)
		public, err := json.Marshal(restored.Result)
		require.NoError(t, err)
		require.NotContains(t, string(public), out.SourceCursor)
		_, err = unmarshalResponsePlaintext(raw, 1)
		require.Error(t, err)
	}
}
