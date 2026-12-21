package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestQueryExecuteProcessOutputAndExitCode(t *testing.T) {
	const result = `{"result_type":"sql","type":"postgres","payload":{"rows":[{"id":7,"note":null}],"row_count":1,"column_names":["id","note"]},"duration_ms":9,"success":true}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "/api/organizations/acme/data-sources/db/queries/orders/execute", r.URL.Path)
		body, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		assert.JSONEq(t, `{"parameters":{"active":false,"limit":0}}`, string(body))
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, result)
	}))
	defer server.Close()
	executable, err := os.Executable()
	require.NoError(t, err)
	for _, tc := range []struct {
		name, parameters string
		exit             int
	}{
		{"success", `{"active":false,"limit":0}`, 0},
		{"array", "[]", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := writeSourceCommandFixture(t, t.TempDir(), "params.json", tc.parameters)
			cmd := exec.CommandContext(t.Context(), executable, "-test.run=^TestCLIOutputProcess$", "--", "query", "execute", "orders", "--data-source", "db", "--parameters-file", path, "--server-url", server.URL+"/api", "--org", "acme", "--api-key", "xto_test_token")
			cmd.Env = []string{"GOMAXPROCS=2", "GOCOVERDIR=" + t.TempDir(), "HOME=" + t.TempDir(), "BRAIDPLANE_TEST_CLI_PROCESS=1"}
			var stdout, stderr bytes.Buffer
			cmd.Stdout, cmd.Stderr = &stdout, &stderr
			err := cmd.Run()
			if tc.exit == 0 {
				require.NoError(t, err, stderr.String())
				require.JSONEq(t, result, stdout.String())
				require.Empty(t, stderr.String())
			} else {
				var exit *exec.ExitError
				require.ErrorAs(t, err, &exit)
				require.Empty(t, stdout.String())
				require.Contains(t, stderr.String(), "parameters JSON must be an object")
			}
			require.Equal(t, tc.exit, cmd.ProcessState.ExitCode())
		})
	}
}

func TestDataSourceConnectorAvailabilityTextAndJSON(t *testing.T) {
	isolateSourceCommandAuth(t)
	const response = `{"connectors":[{"id":"git","availability":{"code":"available"},"methods":[{"name":"https","availability":{"code":"available"}},{"name":"ssh","availability":{"code":"disabled","reason":"Policy","action":"Contact admin"}}]}]}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, "/api/organizations/acme/connector-descriptors", r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, response)
	}))
	defer server.Close()
	for _, format := range []string{"text", "json"} {
		stdout, stderr, err := runCLIForDataSourceTest(t, server.URL, []string{"braidplane", "data-source", "connectors", "--output", format})
		require.NoError(t, err)
		require.Empty(t, stderr)
		if format == "text" {
			require.Equal(t, "git (available)\n  https (available)\n  ssh (disabled) Policy Contact admin\n", stdout)
		} else {
			var got map[string]any
			require.NoError(t, json.Unmarshal([]byte(stdout), &got))
			require.Contains(t, got, "connectors")
			require.Contains(t, stdout, "Contact admin")
		}
	}
}
