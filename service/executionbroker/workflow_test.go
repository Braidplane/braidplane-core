package executionbroker

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWorkflowConnectorEnvelope(t *testing.T) {
	req := scopeTestRequest()
	req.Workflow = true
	req.StatementJSON = json.RawMessage(`{ "sql": "SELECT 1 < 2" }`)
	raw, err := marshalRequestPlaintext(kindQuery, req)
	require.NoError(t, err)
	var legacy struct {
		Statement json.RawMessage `json:"statement_json"`
	}
	require.NoError(t, json.Unmarshal(raw, &legacy))
	require.Equal(t, "null", string(legacy.Statement))
	got, err := unmarshalConnectorExecutionRequest(raw)
	require.NoError(t, err)
	require.Equal(t, req.Workflow, got.Workflow)
	require.Equal(t, req.StatementJSON, got.StatementJSON)
}
