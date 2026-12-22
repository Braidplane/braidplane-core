package main

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestOperatorBootstrapExit(t *testing.T) {
	if os.Getenv("ADMIN_TEST_BOOTSTRAP_EXIT") == "yes" {
		os.Args = []string{"braidplane-admin", "bootstrap", "--user", "alice", "--name", "Alice Example", "--email", "alice@example.test"}
		main()
		return
	}
	binary, err := os.Executable()
	require.NoError(t, err)
	cmd := exec.CommandContext(t.Context(), binary, "-test.run=^TestOperatorBootstrapExit$")
	cmd.Dir = t.TempDir()
	cmd.Env = []string{"ADMIN_TEST_BOOTSTRAP_EXIT=yes"}
	cmd.Stdin = strings.NewReader("synthetic-input")
	var out, diagnostics bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &diagnostics
	var exit *exec.ExitError
	require.ErrorAs(t, cmd.Run(), &exit)
	require.Equal(t, 1, exit.ExitCode())
	require.Empty(t, out.String())
	require.Contains(t, diagnostics.String(), "--email-ownership-verified")
	require.NotContains(t, diagnostics.String(), "synthetic-input")
}

func TestOperatorConfigurationFailures(t *testing.T) {
	isolateOperatorConfig(t)
	for _, tc := range []struct{ args, want string }{
		{"bootstrap --user alice --name Alice --email alice@example.test", "--email-ownership-verified"},
		{"artifact-handoff enable --deployment-profile unknown", "deployment.profile"},
		{"artifact-handoff disable --deployment-profile production", "database.host"},
		{"artifact-handoff status --db-port invalid", "invalid artifact handoff administrator configuration"},
		{"artifact-handoff status --db-ssl-mode invalid", "connect artifact handoff administrator database"},
		{"grant --user alice --db-ssl-mode invalid", "connect administrator database"},
		{"grant --user alice --db-port invalid", "load administrator configuration"},
		{"grant --user alice --db-port", "flag needs an argument: -db-port"},
		{"credential-rekey --after-id 3", "invalid rekey cursor"},
		{"credential-rekey --db-ssl-mode invalid", "connect credential rekey database"},
		{"credential-rekey --encryption-key-hex synthetic-input", "invalid credential rekey configuration"},
	} {
		t.Run(tc.args, func(t *testing.T) {
			var out bytes.Buffer
			err := runAdminCLI(strings.Fields(tc.args), &out, &out)
			require.ErrorContains(t, err, tc.want)
			require.Empty(t, out.String())
			require.NotContains(t, err.Error(), "synthetic-input")
			require.NotContains(t, err.Error(), "synthetic-db-value")
		})
	}
	// Even if the pool becomes eager, it can only dial a disposable socket.
	t.Setenv("DB_HOST", t.TempDir())
	require.ErrorContains(t, runAdminCLI([]string{"credential-rekey", "--db-port", "5432"}, closedOperatorOutput{}, io.Discard), "write credential rekey progress")
	for _, flag := range []string{"--db-port=invalid", "--db-ssl-mode=invalid"} {
		var out bytes.Buffer
		err := runBootstrapCLI([]string{flag}, bootstrapCommand{User: "alice", EmailOwnershipVerified: true}, strings.NewReader("synthetic-input"), &out)
		require.Error(t, err)
		require.NotContains(t, err.Error(), "synthetic-input")
		require.Empty(t, out.String())
	}
}

func TestOperatorInventoryRejectsUnsafeEndpointsAndUnreadablePages(t *testing.T) {
	t.Setenv("BRAIDPLANE_PAT", "synthetic-pat")
	for _, endpoint := range []string{"http://example.test/api", "https://user:synthetic-input@example.test/api", "https://example.test/api?token=synthetic-input", "https://example.test/api#synthetic-input"} {
		err := runInventoryCLI(t.Context(), "inventory users", inventoryCommand{ServerURL: endpoint}, io.Discard)
		require.ErrorContains(t, err, "URL")
		require.NotContains(t, err.Error(), "synthetic-input")
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, "synthetic-invalid-page")
	}))
	defer server.Close()
	t.Setenv("BRAIDPLANE_SERVER_URL", server.URL+"/api")
	for _, resource := range []string{"users", "organizations", "projects", "data-sources", "pipelines", "deployments"} {
		args := []string{"inventory", resource}
		if resource != "users" && resource != "organizations" {
			args = append(args, "--organization", "example")
		}
		var out bytes.Buffer
		err := runAdminCLI(args, &out, &out)
		require.ErrorContains(t, err, "inventory request failed")
		require.Empty(t, out.String())
		require.NotContains(t, err.Error(), "synthetic-pat")
		require.NotContains(t, err.Error(), "synthetic-invalid-page")
	}
	require.ErrorContains(t, writeInventoryPage[int](io.Discard, http.StatusOK, nil), "invalid page")
	require.ErrorIs(t, writeInventoryPage(closedOperatorOutput{}, http.StatusOK, new(int)), io.ErrClosedPipe)
}
