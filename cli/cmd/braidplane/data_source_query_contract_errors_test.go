package main

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func isolateSourceCommandAuth(t *testing.T) {
	t.Helper()
	for _, key := range []string{"BRAIDPLANE_SERVER_URL", "BRAIDPLANE_ORG", "BRAIDPLANE_API_KEY", "BRAIDPLANE_PAT", "BRAIDPLANE_PROJECT", "BRAIDPLANE_ENVIRONMENT"} {
		t.Setenv(key, "")
	}
}

func writeSourceCommandFixture(t *testing.T, dir, name, body string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	require.NoError(t, os.WriteFile(path, []byte(body), 0o600))
	return path
}

func TestSourceQueryAndContractCommandsReportConfigAndAPIErrors(t *testing.T) {
	isolateSourceCommandAuth(t)
	doc := writeSourceCommandFixture(t, t.TempDir(), "orders.json", `{"id":"orders"}`)
	const statement = ` --name Orders --statement-json {"type":"postgres","sql":"SELECT(1)"}`
	for _, tc := range []struct {
		command string
		status  int
		missing string
	}{
		{"data-source list", 200, "missing data source list"},
		{"data-source get db", 200, "missing data source payload"},
		{"data-source create http --name Web --base-url https://example.test", 201, "missing created data source"},
		{"data-source update http db --name Web", 200, "missing updated data source"},
		{"data-source credentials update http db --bearer-token sample", 200, "missing credential-updated data source"},
		{"data-source delete db", 204, ""},
		{"data-source restore db", 204, ""},
		{"data-source test http --base-url https://example.test", 204, ""},
		{"data-source schema get db", 200, "missing data source schema"},
		{"data-source schema refresh db", 202, "missing data source schema import"},
		{"data-source connectors", 200, "missing connector descriptors"},
		{"data-source branch list db", 200, "missing data source branch list"},
		{"data-source test-stored db", 204, ""},
		{"data-source provider onboard google_workspace --name Docs", 201, "missing provider data source install"},
		{"data-source provider install stripe db", 201, "missing provider connector install"},
		{"data-source provider grant refresh db", 200, "missing provider grant metadata"},
		{"data-source provider grant revoke db", 200, "missing provider grant metadata"},
		{"data-source provider grant revoke db --review", 200, "Missing grant review or ETag"},
		{"data-source provider grant rotate db", 201, "missing provider connector install"},
		{"data-source snowflake-onboarding db", 200, "missing Snowflake onboarding"},
		{"data-source provider connect-http db", 200, "missing HTTP OAuth connection"},
		{"data-source provider files db --folder-id folder --drive-id drive --page-token page --mime-type text/plain", 200, "Missing Google Workspace file discovery"},
		{"data-source provider worksheets db --spreadsheet-id sheet", 200, "Missing Google Workspace worksheet metadata"},
		{"data-source provider verify db --file-id book", 200, "Cannot load current Workspace verification revision"},
		{"data-source provider metadata db --file-id file", 200, "Missing Google Workspace file metadata"},
		{"query list", 200, "missing query list"},
		{"query get orders", 200, "missing query payload"},
		{"query create" + statement, 201, "missing created query"},
		{"query update orders" + statement, 200, "missing updated query"},
		{"query delete orders", 204, ""},
		{"query restore orders", 204, ""},
		{"query purge orders", 204, ""},
		{"query execute orders", 200, "missing query execution result"},
		{"query execution list orders", 200, "missing query execution list"},
		{"query execution get orders run", 200, "missing query execution payload"},
		{"query execution summary", 200, "missing query execution summary"},
		{"contract import", 200, "missing ODCS import manifest"},
		{"contract list", 200, "missing ODCS contract list"},
		{"contract get orders", 200, "missing ODCS contract payload"},
		{"contract create --name Orders --odcs-id org.orders", 201, "missing created ODCS contract"},
		{"contract update orders --name Orders --status archived", 200, "missing updated ODCS contract"},
		{"contract revision list orders", 200, "missing ODCS revision list"},
		{"contract revision get orders v1", 200, "missing ODCS revision payload"},
		{"contract revision create orders --file", 201, "missing created ODCS revision"},
		{"contract revision impact orders --from v1 --to v2", 200, "missing ODCS revision impact"},
		{"contract revision inspect orders v1", 200, "missing ODCS inspection"},
	} {
		t.Run(tc.command, func(t *testing.T) {
			args := append([]string{"braidplane"}, strings.Fields(tc.command)...)
			if args[len(args)-1] == "--file" {
				args = append(args, doc)
			}
			switch args[1] {
			case "contract":
				args = append(args, "--project", "sales")
			case "query":
				if tc.command != "query execution summary" {
					args = append(args, "--data-source", "db")
				}
			}
			t.Run("unreadable config", func(t *testing.T) {
				var out bytes.Buffer
				err := runWithRuntime(args, &out, io.Discard, cliRuntime{configPath: t.TempDir()})
				require.ErrorContains(t, err, "read CLI config")
				require.Empty(t, out.String())
			})
			for _, response := range []struct {
				name       string
				status     int
				body, want string
			}{
				{"denied", 403, `{"error":{"code":"denied","message":"access refused"}}`, "access refused"},
				{"truncated", 502, "{", "unexpected EOF"},
				{"missing", tc.status, "", tc.missing},
			} {
				if response.want == "" {
					continue
				}
				t.Run(response.name, func(t *testing.T) {
					server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
						if response.name == "truncated" {
							w.Header().Set("Content-Length", "100")
						}
						if response.body != "" {
							w.Header().Set("Content-Type", "application/json")
						}
						w.WriteHeader(response.status)
						_, _ = io.WriteString(w, response.body)
					}))
					defer server.Close()
					stdout, _, err := runCLIForDataSourceTest(t, server.URL, args)
					if strings.HasPrefix(tc.command, "data-source provider verify ") && response.name == "truncated" {
						require.ErrorContains(t, err, "load Workspace verification revision")
					} else {
						require.ErrorContains(t, err, response.want)
					}
					require.Empty(t, stdout)
				})
			}
		})
	}
}

func TestSourceQueryAndContractCommandsRejectInvalidInputsLocally(t *testing.T) {
	isolateSourceCommandAuth(t)
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("invalid input reached API") }))
	defer server.Close()
	check := func(t *testing.T, command, want string, extra ...string) {
		t.Helper()
		args := append([]string{"braidplane"}, strings.Fields(command)...)
		args = append(args, extra...)
		switch args[1] {
		case "contract":
			args = append(args, "--project", "sales")
		case "query":
			args = append(args, "--data-source", "db")
		}
		out, _, err := runCLIForDataSourceTest(t, server.URL, args)
		require.ErrorContains(t, err, want, command)
		require.Empty(t, out)
	}
	for _, list := range []string{"query list", "query execution list orders", "data-source list", "contract list", "contract revision list orders"} {
		check(t, list+" --limit=-1", "limit must be zero or greater")
		check(t, list+" --order random", "order must be asc or desc")
		check(t, list+" --direction up", "direction must be next or prev")
	}
	for _, provider := range []string{"postgres", "mysql", "mongodb", "ftp"} {
		check(t, "data-source test "+provider+" --database sales", "set --host")
		check(t, "data-source test "+provider+" --host db --database sales", "set --port")
		check(t, "data-source credentials update "+provider+" db --password sample", "set --username")
		if provider != "mysql" {
			check(t, "data-source credentials update "+provider+" db --username reader", "set password")
		}
	}
	const sql = ` --statement-json {"type":"postgres","sql":"SELECT(1)"}`
	const create = "query create --name Orders"
	const impact = "contract revision impact orders --from v1 --to v2"
	for _, tc := range []struct{ command, want string }{
		{"data-source create", "set type"},
		{"data-source create http", "set --name"},
		{"data-source create google_workspace --name Docs", "provider onboard"},
		{"data-source test", "set type"},
		{"data-source update", "set type"},
		{"data-source update http", "set data-source-slug"},
		{"data-source update http web --read-only --read-write", "only one"},
		{"data-source update stripe pay --stripe-mode live", "separate Stripe"},
		{"data-source update stripe pay --read-write", "read-only"},
		{"data-source credentials update", "set type"},
		{"data-source credentials update http", "set data-source-slug"},
		{"data-source credentials update google_workspace docs", "managed through OAuth"},
		{"data-source credentials update github repo", "organization connection"},
		{"data-source credentials update snowflake db", "set --snowflake-auth-type"},
		{"data-source credentials update git repo", "set --git-auth-type"},
		{"data-source credentials update git repo --git-auth-type ftp", "https or ssh"},
		{"data-source credentials update git repo --git-auth-type ssh", "set ssh private key"},
		{"data-source test google_workspace", "OAuth-connected"},
		{"data-source test postgres --host db --database sales --port 5432 --ssl-mode bad", "ssl-mode is invalid"},
		{"data-source test bigquery", "set --project-id"},
		{"data-source test git", "set --repo-url"},
		{"data-source test gitlab", "set --project-id"},
		{"data-source test github", "set --repository-id"},
		{"data-source test github --repo-url git", "organization connections"},
		{"data-source create github --name Repo", "set --repository-id"},
		{"data-source create gitlab --name Repo", "set --project-id"},
		{"data-source test s3 --bucket sales", "set --region"},
		{"data-source provider onboard google_workspace --name Docs --timeout-seconds 1", "not a Workspace"},
		{"data-source provider onboard stripe --name Pay --stripe-mode bad", "test or live"},
		{"data-source provider onboard stripe --name Pay --stripe-mode live --timeout-seconds 1", "read-only grant"},
		{"data-source provider onboard hubspot --name CRM --timeout-seconds=-1", "must be positive"},
		{"data-source provider onboard gitlab --name Repo", "organization settings"},
		{"data-source provider onboard unknown --name Repo", "provider must be"},
		{"data-source provider install stripe db --intent invalid", "intent must be"},
		{"data-source provider install bigquery db --intent enable_bigquery_writes", "review write access"},
		{"query list --sort-by bad", "sort-by must be"},
		{"query execution list orders --sort-by bad", "sort-by must be"},
		{create, "set --statement-json"},
		{create + sql + " --statement-file missing", "set only one"},
		{create + sql + " --parameters-json {}", "must be an array"},
		{create + sql + " --row-limit=-1", "row-limit must be"},
		{"query update orders --name Orders" + sql + " --timeout-seconds=-1", "timeout-seconds must be"},
		{"query execute orders --parameters-json null", "must be an object"},
		{create + ` --statement-json {"type":"google_workspace"}`, "validate Google Workspace"},
		{create + ` --statement-json {"type":"other"}`, "unsupported type"},
		{"contract import --apply", "requires --expected-commit"},
		{"contract update orders --name Orders --status invalid", "active or archived"},
		{"contract revision inspect orders latest", "select an exact revision"},
		{"contract revision inspect orders v1 --shape-only", "requires --object"},
		{impact + " --from-plan abc", "from pipeline must be"},
		{impact + " --from-pipeline sync", "to pipeline must be"},
		{impact + " --from-pipeline sync --to-pipeline sync", "both exact plan digests"},
		{"contract revision impact orders --from bad! --to v1", "from revision slug"},
		{"contract revision impact orders --from v1 --to bad!", "to revision slug"},
	} {
		t.Run(tc.command, func(t *testing.T) { check(t, tc.command, tc.want) })
	}
	bad := writeSourceCommandFixture(t, t.TempDir(), "invalid.json", "{")
	for _, cmd := range []string{"contract update bad! --name Orders --status active", "contract revision list bad!", "contract revision get bad! v1", "contract revision inspect bad! v1", "contract revision impact bad! --from v1 --to v2"} {
		check(t, cmd, "contract slug must be a valid slug")
	}
	for _, cmd := range []string{"contract revision get orders bad!", "contract revision inspect orders bad!"} {
		check(t, cmd, "revision slug must be a valid slug")
	}
	check(t, "contract revision create bad!", "contract slug must be a valid slug", "--file", bad)
	missing := filepath.Join(t.TempDir(), "missing.json")
	check(t, create+sql, "read parameters JSON file", "--parameters-file", missing)
	check(t, "query execute orders", "read parameters JSON file", "--parameters-file", missing)
	check(t, "query update orders --name Orders", "read statement JSON file", "--statement-file", missing)
	for _, cmd := range []string{create, "query update orders --name Orders"} {
		check(t, cmd+sql, "read contracts JSON file", "--contracts-file", missing)
	}
	check(t, "contract revision create orders", "valid JSON", "--file", bad)
	check(t, "contract create --odcs-id sales", "name and odcs-id", "--name", " ")
	check(t, "contract update orders --status active", "name is required", "--name", " ")
	for _, cmd := range []string{"update", "test", "credentials update"} {
		check(t, "data-source "+cmd, "do not combine", "--host", "db", "--file", bad)
		check(t, "data-source "+cmd, "decode data-source request file", "--file", bad)
	}
	check(t, "data-source update", "do not combine --active", "--active", "--file", bad)
	for _, tc := range []struct{ command, file, want string }{
		{"create", "{}", "set type"},
		{"create", `{"type":"bad"}`, "unsupported data source type"},
		{"create", `{"type":"http"}`, "set name"},
		{"test", `{"type":"postgres"}`, "set config"},
		{"test", `{"type":"postgres","config":{}}`, "set credentials"},
		{"credentials update", `{"type":"git"}`, "set slug"},
		{"update", `{"type":"google_workspace","slug":"docs","config":{"access_mode":"all"}}`, "selected_files"},
		{"test", `{"type":"snowflake","config":{"wif_objects":[{"privilege":"DELETE","name":"orders"}]}}`, "SELECT or INSERT"},
	} {
		check(t, "data-source "+tc.command, tc.want, "--file", writeSourceCommandFixture(t, t.TempDir(), "request.json", tc.file))
	}
}
