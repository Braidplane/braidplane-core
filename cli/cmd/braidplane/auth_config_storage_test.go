package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCLIAuthRejectsMalformedSavedConfigUnlessPATFlagsAreComplete(t *testing.T) {
	runtime := isolatedCredentialCommandRuntime(t)
	require.NoError(t, os.WriteFile(runtime.configPath, []byte("server_url = ["), 0o600))
	for _, command := range []string{"user profile get", "api-key list", "alert policy list", "logout"} {
		out, err := runCLIWithCredentialLeakChecks(t, runtime, command)
		require.ErrorContains(t, err, "parse CLI config")
		require.Empty(t, out)
	}
	_, err := runtime.resolveEnvironmentSlug("")
	require.ErrorContains(t, err, "parse CLI config")
	_, err = runtime.resolvePATAuthConfig(cliAuthConfig{})
	require.ErrorContains(t, err, "parse CLI config")
	data, err := os.ReadFile(runtime.configPath)
	require.NoError(t, err)
	require.Equal(t, "server_url = [", string(data))

	// A complete explicit source takes precedence over damaged metadata.
	cfg, err := runtime.resolvePATAuthConfig(cliAuthConfig{ServerURL: "https://example.invalid", Organization: "acme", PAT: "explicit"})
	require.NoError(t, err)
	require.Equal(t, "explicit", cfg.PAT)
}

func TestCLIStoredCredentialsRequireSafeServerAndMatchingTokenType(t *testing.T) {
	runtime := isolatedCredentialCommandRuntime(t)
	saved := cliAuthConfig{ServerURL: "https://example.invalid/", Organization: "acme"}
	require.NoError(t, saveLoginMetadata(runtime.configPath, saved))
	for _, target := range []string{"https://example.invalid/?query", "https://example.invalid/#fragment"} {
		t.Setenv("BRAIDPLANE_SERVER_URL", target)
		_, err := runtime.resolveAuthConfig(cliAuthConfig{})
		require.ErrorContains(t, err, "server URL must not include")
		_, err = runtime.resolvePATAuthConfig(cliAuthConfig{})
		require.ErrorContains(t, err, "server URL must not include")
		_, err = runtime.resolveAccountPATAuthConfig(cliAuthConfig{})
		require.ErrorContains(t, err, "server URL must not include")
		_, err = (apiKeyManagementAuthFlags{}).resolveAuthConfig(&runtime)
		require.ErrorContains(t, err, "server URL must not include")
	}
	t.Setenv("BRAIDPLANE_SERVER_URL", "")
	_, err := runtime.resolvePATAuthConfig(cliAuthConfig{})
	require.ErrorContains(t, err, "load stored CLI token")
	store := runtime.credentialStore
	require.NoError(t, store.Set(credentialTypeAPIKey, "acme", "https://example.invalid", "stored-key"))
	require.NoError(t, store.Set(credentialTypePAT, "acme", "https://example.invalid", "stored-pat"))
	key, err := (apiKeyManagementAuthFlags{}).resolveAuthConfig(&runtime)
	require.NoError(t, err)
	require.Equal(t, "stored-key", key.APIKey)
	require.Empty(t, key.PAT)
	account, err := runtime.resolveAccountPATAuthConfig(cliAuthConfig{})
	require.NoError(t, err)
	require.Equal(t, "stored-pat", account.PAT)
	require.Empty(t, account.APIKey)
}

func TestCLILoginRejectsAmbiguousCredentialsAndStorageFailures(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, "{}")
	}))
	t.Cleanup(server.Close)
	for _, tc := range []struct{ flags, want string }{
		{"--api-key fixture-manager", "store CLI API key"},
		{"--pat fixture-manager", "store CLI personal access token"},
		{"--api-key fixture-manager --pat fixture-manager", "choose either"},
	} {
		t.Run(tc.flags, func(t *testing.T) {
			runtime := isolatedCredentialCommandRuntime(t)
			runtime.credentialStore = failingDeleteCredentialStore{err: io.ErrClosedPipe}
			out, err := runCLIWithCredentialLeakChecks(t, runtime, "login --org acme --server-url "+server.URL+" "+tc.flags)
			require.ErrorContains(t, err, tc.want)
			require.Empty(t, out)
			require.NoFileExists(t, runtime.configPath)
		})
	}
	runtime := isolatedCredentialCommandRuntime(t)
	runtime.configPath = t.TempDir()
	command := "login --org acme --server-url " + server.URL + " --pat fixture-manager --insecure-store-api-key-in-config"
	out, err := runCLIWithCredentialLeakChecks(t, runtime, command)
	require.ErrorContains(t, err, "write CLI config")
	require.Empty(t, out)
	runtime.configPath = filepath.Join(runtime.configPath, "file")
	require.NoError(t, os.WriteFile(runtime.configPath, []byte("preserve"), 0o600))
	runtime.configPath = filepath.Join(runtime.configPath, "config.toml")
	out, err = runCLIWithCredentialLeakChecks(t, runtime, command)
	require.ErrorContains(t, err, "create CLI config directory")
	require.Empty(t, out)
}
