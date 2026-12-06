package e2e

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func mcpODCSArguments(t *testing.T, project, contract, revision, body string, query map[string]string) string {
	t.Helper()
	path := map[string]string{"project_slug": project}
	if contract != "" {
		path["contract_slug"] = contract
	}
	if revision != "" {
		path["revision_slug"] = revision
	}
	args := map[string]any{"path": path}
	if body != "" {
		args["body"] = json.RawMessage(body)
	}
	if query != nil {
		args["query"] = query
	}
	raw, err := json.Marshal(args)
	require.NoError(t, err)
	return string(raw)
}
