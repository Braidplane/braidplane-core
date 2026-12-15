package executionbroker

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/Braidplane/braidplane-core/connector/s3"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	"github.com/stretchr/testify/require"
)

func TestS3CheckpointWorkerRequest(t *testing.T) {
	t.Parallel()
	require.Nil(t, s3.VersionCheckpoint(t.Context()))
	for _, bound := range []string{"", `{"cursor":"previous"}`} {
		ctx := s3.WithVersionCheckpoint(t.Context(), json.RawMessage(bound))
		request := queriessvc.ConnectorExecutionRequest{DataSourceType: model.DataSourceTypeS3, StatementJSON: json.RawMessage(`{"operation":"version_changes"}`), S3VersionCheckpoint: s3.VersionCheckpoint(ctx)}
		raw, err := marshalRequestPlaintext(kindQuery, request)
		require.NoError(t, err)
		decoded, err := unmarshalConnectorExecutionRequest(raw)
		require.NoError(t, err)
		worker, err := bindS3Checkpoint(t.Context(), decoded)
		require.NoError(t, err)
		require.Equal(t, &bound, s3.VersionCheckpoint(worker))
		decoded.SinkExecution = true
		_, err = bindS3Checkpoint(t.Context(), decoded)
		require.Error(t, err)
		decoded.SinkExecution = false
		decoded.StatementJSON = json.RawMessage(`{"operation":"read"}`)
		_, err = bindS3Checkpoint(t.Context(), decoded)
		require.Error(t, err)
	}
}

func TestS3VersionCandidateOnlyCrossesEncryptedWorkerProtocol(t *testing.T) {
	t.Parallel()
	const candidate = "synthetic-candidate"
	out := result.NewS3Result(&result.FileResult{Operation: s3.VersionChanges, VersionCursor: candidate, Rows: []map[string]any{{"key": "fixture"}}, RowCount: 1}, 0, nil)
	raw, err := marshalResponsePlaintext(encryptedResponse{Result: out, resultRuntimeMaxBytes: 4096})
	require.NoError(t, err)
	restored, err := unmarshalResponsePlaintext(raw, 4096)
	require.NoError(t, err)
	file, ok := restored.Result.S3()
	require.True(t, ok)
	require.Equal(t, candidate, file.VersionCursor)
	require.Equal(t, "fixture", file.Rows[0]["key"])
	public, err := json.Marshal(restored.Result)
	require.NoError(t, err)
	require.NotContains(t, string(public), candidate)
	_, err = unmarshalResponsePlaintext(raw, 1)
	require.Error(t, err)
	_, err = unmarshalResponsePlaintext([]byte(strings.Replace(string(raw), s3.VersionChanges, "read", 1)), 4096)
	require.Error(t, err)
}
