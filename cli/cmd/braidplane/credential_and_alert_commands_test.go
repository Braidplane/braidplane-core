package main

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func isolatedCredentialCommandRuntime(t *testing.T) cliRuntime {
	t.Helper()
	for _, key := range []string{"BRAIDPLANE_SERVER_URL", "BRAIDPLANE_ORG", "BRAIDPLANE_API_KEY", "BRAIDPLANE_PAT", "BRAIDPLANE_ENVIRONMENT"} {
		t.Setenv(key, "")
	}
	return cliRuntime{configPath: filepath.Join(t.TempDir(), "config.toml"), credentialStore: newMemoryCredentialStore()}
}

func runCLIWithCredentialLeakChecks(t *testing.T, runtime cliRuntime, command string) (string, error) {
	t.Helper()
	var out, stderr bytes.Buffer
	err := runWithRuntime(append([]string{"braidplane"}, strings.Fields(command)...), &out, &stderr, runtime)
	require.NotContains(t, stderr.String(), "issued-once")
	for _, secret := range []string{"fixture-manager", "private-value"} {
		require.NotContains(t, stderr.String(), secret)
		require.NotContains(t, out.String(), secret)
		if err != nil {
			require.NotContains(t, err.Error(), secret)
		}
	}
	return out.String(), err
}

func TestCLIManagementCommandsKeepFailedResponsesAndTokensOutOfOutput(t *testing.T) {
	const policy = " --name ops --scope project --project orders --severity warning --destination email"
	const pat = "user personal-access-token "
	for _, tc := range []struct {
		command string
		success int
	}{
		{pat + "list", 200},
		{pat + "get child", 200},
		{pat + "create --name child", 201},
		{pat + "update child --name new", 200},
		{pat + "rotate child", 200},
		{pat + "revoke child", 204},
		{"api-key list", 200},
		{"api-key get child", 200},
		{"api-key create --name child --role viewer", 201},
		{"api-key update child --name new", 200},
		{"api-key rotate child", 200},
		{"api-key revoke child", 204},
		{"alert connection list", 200},
		{"alert connection create --name ops", 201},
		{"alert connection connect ops", 201},
		{"alert connection disconnect ops", 200},
		{"notification list", 200},
		{"notification show notice", 200},
		{"event list", 200},
		{"user profile get", 200},
		{"user profile update --full-name Alice", 200},
		{"alert destination list", 200},
		{"alert destination show email", 200},
		{"alert destination create --name ops --recipient ops@example.invalid", 201},
		{"alert destination update email --name ops --recipient ops@example.invalid --enabled", 200},
		{"alert destination delete email", 204},
		{"alert destination test email", 202},
		{"alert policy list", 200},
		{"alert policy show ops", 200},
		{"alert policy create" + policy, 201},
		{"alert policy update ops --enabled" + policy, 200},
		{"alert policy delete ops", 204},
	} {
		t.Run(tc.command, func(t *testing.T) {
			runtime := isolatedCredentialCommandRuntime(t)
			out, err := runCLIWithCredentialLeakChecks(t, runtime, tc.command)
			require.ErrorContains(t, err, "missing CLI")
			require.Empty(t, out)
			t.Setenv("BRAIDPLANE_ORG", "acme")
			if strings.HasPrefix(tc.command, "user ") {
				t.Setenv("BRAIDPLANE_PAT", "fixture-manager")
			} else {
				t.Setenv("BRAIDPLANE_API_KEY", "fixture-manager")
			}

			for _, reply := range []struct {
				name             string
				status           int
				mime, body, want string
			}{
				{"interrupted", http.StatusBadGateway, "text/plain", "private-value", "unexpected EOF"},
				{"denied", http.StatusForbidden, "application/json", `{"error":{"code":"DENIED","validation_errors":[{"field":"token","code":"INVALID","message":"private-value"}]}}`, "DENIED"},
				{"malformed", tc.success, "application/json", `{"token":"private-value"`, "unexpected end of JSON input"},
				{"html", tc.success, "text/html", "private-value", "missing"},
			} {
				if tc.success == http.StatusNoContent && reply.status == tc.success {
					continue
				}
				t.Run(reply.name, func(t *testing.T) {
					server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						if tc.command == "api-key update child --name new" && r.Method == http.MethodGet {
							w.Header().Set("Content-Type", "application/json")
							_, _ = io.WriteString(w, apiKeyMetadataJSON("child", "old"))
							return
						}
						if reply.name == "interrupted" {
							w.Header().Set("Content-Length", "100")
						}
						w.Header().Set("Content-Type", reply.mime)
						w.WriteHeader(reply.status)
						_, _ = io.WriteString(w, reply.body)
					}))
					t.Cleanup(server.Close)
					t.Setenv("BRAIDPLANE_SERVER_URL", server.URL)
					out, err := runCLIWithCredentialLeakChecks(t, runtime, tc.command)
					require.Empty(t, out)
					require.ErrorContains(t, err, reply.want)
					if reply.name == "denied" {
						require.ErrorContains(t, err, `field="token" code="INVALID"`)
					}
				})
			}
		})
	}
}

func TestCLIKeyAndPATLifecycleUsesScopedCredentialsAndOneTimeSecrets(t *testing.T) {
	for _, tc := range []struct{ command, path, sort, collection, token string }{
		{"api-key", "/organizations/acme/api-keys", "api_key_name", "api_keys", "fixture-manager-key"},
		{"user personal-access-token", "/users/profile/personal-access-tokens", "personal_access_token_name", "personal_access_tokens", "fixture-manager-pat"},
	} {
		t.Run(tc.command, func(t *testing.T) {
			runtime := isolatedCredentialCommandRuntime(t)
			t.Setenv("BRAIDPLANE_ORG", "acme")
			t.Setenv("BRAIDPLANE_API_KEY", "fixture-manager-key")
			t.Setenv("BRAIDPLANE_PAT", "fixture-manager-pat")
			for _, step := range []struct{ args, method, suffix, body, want string }{
				{"list --cursor abc --direction next --order asc --limit 3 --sort-by " + tc.sort, "GET", "", "{\"" + tc.collection + "\":[],\"next_cursor\":\"page-two\"}", "page-two"},
				{"get child", "GET", "/child", `{"slug":"child","token":"private-value"}`, "child"},
				{"rotate child", "POST", "/child/rotate", `{"slug":"child","token":"issued-once"}`, "issued-once"},
				{"revoke child", "DELETE", "/child", "", ""},
			} {
				t.Run(step.args, func(t *testing.T) {
					var calls atomic.Int32
					server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						calls.Add(1)
						if r.URL.Path != tc.path+step.suffix || r.Method != step.method || r.Header.Get("Authorization") != "Bearer "+tc.token {
							t.Error("wrong credential scope, method or path")
						}
						if step.suffix == "" && r.URL.Query().Encode() != "cursor=abc&direction=next&limit=3&order=asc&sort_by="+tc.sort {
							t.Errorf("unexpected pagination %s", r.URL.RawQuery)
						}
						if step.body == "" {
							w.WriteHeader(http.StatusNoContent)
							return
						}
						w.Header().Set("Content-Type", "application/json")
						_, _ = io.WriteString(w, step.body)
					}))
					t.Cleanup(server.Close)
					t.Setenv("BRAIDPLANE_SERVER_URL", server.URL)
					out, err := runCLIWithCredentialLeakChecks(t, runtime, tc.command+" "+step.args)
					require.NoError(t, err)
					require.Equal(t, int32(1), calls.Load())
					if step.want == "" {
						require.Empty(t, out)
					} else {
						require.Equal(t, 1, strings.Count(out, step.want))
					}
				})
			}
		})
	}
}

func TestCLIKeyAndPATRequestsPreserveExplicitExpirationAndClearing(t *testing.T) {
	const pat = "user personal-access-token "
	const expiration = "2030-01-02T03:04:05Z"
	for _, tc := range []struct{ command, body string }{
		{pat + "update child --name new", `{"name":"new"}`},
		{pat + "update child --name new --clear-description --clear-expiration", `{"name":"new","description":null,"expires_at":null}`},
		{pat + "update child --name new --description note --expires-at " + expiration, `{"name":"new","description":"note","expires_at":"2030-01-02T03:04:05Z"}`},
		{pat + "create --name new --expires-at " + expiration, `{"name":"new","expires_at":"2030-01-02T03:04:05Z"}`},
		{"api-key create --name new --role viewer --expires-at " + expiration, `{"name":"new","role":"viewer","expires_at":"2030-01-02T03:04:05Z"}`},
	} {
		t.Run(tc.command, func(t *testing.T) {
			runtime := isolatedCredentialCommandRuntime(t)
			t.Setenv("BRAIDPLANE_ORG", "acme")
			t.Setenv("BRAIDPLANE_PAT", "fixture-manager-pat")
			t.Setenv("BRAIDPLANE_API_KEY", "fixture-manager-key")
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				assert.JSONEq(t, tc.body, string(body))
				w.Header().Set("Content-Type", "application/json")
				if r.Method == http.MethodPost {
					w.WriteHeader(http.StatusCreated)
				}
				_, _ = io.WriteString(w, `{"name":"new"}`)
			}))
			t.Cleanup(server.Close)
			t.Setenv("BRAIDPLANE_SERVER_URL", server.URL)
			out, err := runCLIWithCredentialLeakChecks(t, runtime, tc.command)
			require.NoError(t, err)
			require.Contains(t, out, "new")
		})
	}
}

func TestCLICredentialAndAlertFlagsFailBeforeRequests(t *testing.T) {
	runtime := isolatedCredentialCommandRuntime(t)
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, _ *http.Request) { t.Error("invalid flags reached API") }))
	t.Cleanup(server.Close)
	t.Setenv("BRAIDPLANE_SERVER_URL", server.URL)
	t.Setenv("BRAIDPLANE_ORG", "acme")
	t.Setenv("BRAIDPLANE_API_KEY", "fixture-manager")
	const pat = "user personal-access-token "
	const policy = "alert policy create --name ops --destination email "
	for _, tc := range []struct{ command, want string }{
		{pat + "list --sort-by api_key_name", "unsupported sort-by"},
		{"api-key list --sort-by personal_access_token_name", "unsupported sort-by"},
		{pat + "create --name child --expires-at tomorrow", "RFC3339"},
		{"api-key create --name child --role viewer --expires-at tomorrow", "RFC3339"},
		{pat + "update child --name new --expires-at bad", "RFC3339"},
		{pat + "update child --name new --expires-at bad --clear-expiration", "cannot be used together"},
		{pat + "update child --name new --description text --clear-description", "cannot be used together"},
		{"alert destination list --direction back", "direction must"},
		{"alert destination list --sort-by name", "sort-by must"},
		{"alert destination list --order up", "order must"},
		{"alert policy list --direction back", "direction must"},
		{"alert policy list --sort-by name", "sort-by must"},
		{"alert policy list --order up", "order must"},
		{policy + "--scope project --project orders --environment prod", "must not include"},
		{policy + "--scope project_environment", "set --project"},
		{policy + "--scope project_environment --project orders", "set --environment"},
		{policy + "--scope organization --project orders", "must not include"},
		{policy + "--severity unknown", "severity must"},
		{policy + "--lifecycle-state unknown", "lifecycle-state must"},
		{policy + "--source-kind unknown", "source-kind must"},
		{policy + "--source-action execute", "source-action requires"},
		{policy + "--source-kind pipeline_run --source-action unknown", "source-action must"},
		{policy + "--source-ref orders", "source-ref requires"},
		{"alert destination create --name ops --type slack --recipient ops@example.invalid", "only supported"},
		{"alert destination create --name ops --type email --connection-slug chat", "only supported"},
		{"alert destination create --name ops --type slack", "set --connection-slug"},
	} {
		t.Run(tc.command, func(t *testing.T) {
			out, err := runCLIWithCredentialLeakChecks(t, runtime, tc.command)
			require.Empty(t, out)
			require.ErrorContains(t, err, tc.want)
		})
	}
}
