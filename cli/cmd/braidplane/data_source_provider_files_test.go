package main

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDataSourceTestConnectionResolvesProviderSecretFiles(t *testing.T) {
	isolateSourceCommandAuth(t)
	for _, tc := range []struct{ provider, config, credentials string }{
		{"git", `{"repo_url":"ssh://git@example.test/repo","default_branch":"main"}`, `{"auth_type":"ssh","ssh_private_key_file":"key","ssh_known_hosts_file":"hosts","ssh_passphrase_file":"pass"}`},
		{"ftp", `{"host":"files.example.test","port":21,"base_path":"/in","connect_timeout":8,"allow_private_hosts":false}`, `{"username":"reader","password_file":"pass"}`},
		{"bigquery", `{"project_id":"sales","default_dataset":"orders","location":"EU","maximum_bytes_billed":5000000000,"timeout_seconds":12}`, `{"service_account_json_file":"account"}`},
		{"snowflake", `{"account":"sales","warehouse":"small","database":"orders","schema":"public"}`, `{"auth_type":"password","username":"reader","password_file":"pass"}`},
		{"hubspot", `{"timeout_seconds":8}`, `{"private_app_token_file":"pass"}`},
	} {
		t.Run(tc.provider, func(t *testing.T) {
			dir := t.TempDir()
			writeSourceCommandFixture(t, dir, "pass", " synthetic ")
			writeSourceCommandFixture(t, dir, "key", "fixture-key\n")
			writeSourceCommandFixture(t, dir, "hosts", "example.test fixture")
			writeSourceCommandFixture(t, dir, "account", dataSourceTestServiceAccountJSONValue)
			request := fmt.Sprintf(`{"type":%q,"config":%s,"credentials":%s}`, tc.provider, tc.config, tc.credentials)
			path := writeSourceCommandFixture(t, dir, "connection.json", request)
			want := strings.NewReplacer(`_file":"pass"`, `":" synthetic "`, `_file":"key"`, `":"fixture-key\n"`, `_file":"hosts"`, `":"example.test fixture"`, `_file":"account"`, `":`+jsonString(t, dataSourceTestServiceAccountJSONValue)).Replace(request)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, http.MethodPost, r.Method)
				assert.Equal(t, "/api/organizations/acme/data-sources/test-connection", r.URL.Path)
				body, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				assert.JSONEq(t, want, string(body))
				w.WriteHeader(http.StatusNoContent)
			}))
			defer server.Close()
			out, stderr, err := runCLIForDataSourceTest(t, server.URL, []string{"braidplane", "data-source", "test", "--file", path})
			require.NoError(t, err)
			require.Empty(t, stderr)
			require.Contains(t, out, tc.provider)
			require.NotContains(t, out, "synthetic")
		})
	}
}

func TestDataSourceProviderFilesRejectUnknownFieldsAndInvalidSecrets(t *testing.T) {
	dir := t.TempDir()
	writeSourceCommandFixture(t, dir, "empty", "")
	for _, provider := range strings.Fields("postgres mysql mongodb ftp git github gitlab s3 snowflake bigquery http hubspot stripe google_workspace") {
		t.Run(provider, func(t *testing.T) {
			path := writeSourceCommandFixture(t, dir, "config.json", fmt.Sprintf(`{"type":%q,"slug":"db","config":{"typo":1}}`, provider))
			_, _, err := updateDataSourceBodyFromFile(path)
			require.ErrorContains(t, err, `unknown field "typo"`)
			path = writeSourceCommandFixture(t, dir, "credentials.json", fmt.Sprintf(`{"type":%q,"slug":"db","credentials":{"typo":1}}`, provider))
			_, _, _, err = dataSourceCredentialsBodyFromFile(path, true)
			switch provider {
			case "github", "gitlab":
				require.ErrorContains(t, err, "organization connections")
			case "google_workspace":
				require.ErrorContains(t, err, "provider OAuth")
			default:
				require.ErrorContains(t, err, `unknown field "typo"`)
			}
		})
	}
	for _, tc := range []struct{ provider, credentials, want string }{
		{"bigquery", `{}`, "set service-account JSON"},
		{"snowflake", `{"auth_type":"workload_identity","password_file":"unused"}`, "do not set Snowflake password"},
		{"snowflake", `{"auth_type":"password","password_file":"empty"}`, "password file is empty"},
		{"hubspot", `{"private_app_token_file":"absent"}`, "read private app token file"},
		{"git", `{"auth_type":"https","token_file":"absent"}`, "read git token file"},
		{"git", `{"auth_type":"ssh"}`, "set ssh private key"},
		{"git", `{"auth_type":"ssh","ssh_private_key":"key","ssh_passphrase_file":"absent"}`, "read ssh passphrase file"},
		{"git", `{"auth_type":"ssh","ssh_private_key":"key"}`, "set ssh known hosts"},
		{"s3", `{}`, "set access key id"},
		{"s3", `{"access_key_id":"id"}`, "set secret access key"},
		{"s3", `{"access_key_id":"id","secret_access_key":"key","session_token_file":"absent"}`, "read session token file"},
		{"http", `{"oauth":{"grant_type":"client_credentials"}}`, "set client secret"},
		{"http", `{"api_key_file":"absent"}`, "read API key file"},
		{"http", `{"password_file":"absent"}`, "read password file"},
		{"http", `{"bearer_token_file":"absent"}`, "read bearer token file"},
		{"http", `{"secret_header_files":{"X-Key":"absent"}}`, "read secret header file"},
	} {
		t.Run(tc.want, func(t *testing.T) {
			path := writeSourceCommandFixture(t, dir, "request.json", fmt.Sprintf(`{"type":%q,"slug":"db","credentials":%s}`, tc.provider, tc.credentials))
			_, _, _, err := dataSourceCredentialsBodyFromFile(path, true)
			require.ErrorContains(t, err, tc.want)
		})
	}
	_, _, err := testDataSourceBodyFromFile(filepath.Join(dir, "missing"))
	require.ErrorContains(t, err, "read data-source request file")
}

func TestWorkspaceUpdateFilePreservesSelectedFilesAndReadOnly(t *testing.T) {
	path := writeSourceCommandFixture(t, t.TempDir(), "update.json", `{"type":"google_workspace","slug":"docs","read_only":true,"config":{"access_mode":"selected_files"}}`)
	body, slug, err := updateDataSourceBodyFromFile(path)
	require.NoError(t, err)
	require.Equal(t, "docs", slug)
	require.Equal(t, map[string]any{"read_only": true, "config": map[string]any{"access_mode": "selected_files"}}, jsonObject(t, body))
}
