package executionbroker

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

func TestGitBranchCursorWorker(t *testing.T) {
	t.Parallel()
	previous := "previous"
	for _, source := range []model.DataSourceType{model.DataSourceTypeGit, model.DataSourceTypeGithub, model.DataSourceTypeGitlab} {
		request := queriessvc.ConnectorExecutionRequest{DataSourceType: source, StatementJSON: json.RawMessage(`{"type":"git","operation":"read","path":"orders.csv","format":"csv"}`), GitBranchCursor: &previous}
		raw, err := marshalRequestPlaintext(kindQuery, request)
		require.NoError(t, err)
		decoded, err := unmarshalConnectorExecutionRequest(raw)
		require.NoError(t, err)
		ctx, err := bindSourceCheckpoint(t.Context(), decoded)
		require.NoError(t, err)
		require.Equal(t, &previous, git.BranchCursor(ctx))
		decoded.SinkExecution = true
		_, err = bindSourceCheckpoint(t.Context(), decoded)
		require.Error(t, err)
		decoded.SinkExecution = false
		decoded.WorkspaceVersion = new(string)
		_, err = bindSourceCheckpoint(t.Context(), decoded)
		require.Error(t, err)
	}
	out := result.NewGitResult(&result.FileResult{Format: "csv", Operation: "read", BranchCursor: "hidden-position"}, 0, nil)
	raw, err := marshalResponsePlaintext(encryptedResponse{Result: out, resultRuntimeMaxBytes: 4096})
	require.NoError(t, err)
	restored, err := unmarshalResponsePlaintext(raw, 4096)
	require.NoError(t, err)
	data, ok := restored.Result.Git()
	require.True(t, ok)
	require.Equal(t, "hidden-position", data.BranchCursor)
	public, err := json.Marshal(restored.Result)
	require.NoError(t, err)
	require.NotContains(t, string(public), "hidden-position")
	_, err = unmarshalResponsePlaintext(raw, 1)
	require.Error(t, err)
}
