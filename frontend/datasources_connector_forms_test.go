package frontend

import (
	"encoding/json"
	"net/url"
	"strings"
	"testing"

	"github.com/gofiber/fiber/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
	"github.com/Braidplane/braidplane-core/frontend/views"
)

func TestDataSourceConnectorForm_SettingsRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		kind, fields, secret, key, value string
		edit                             func(views.DataSourceUpdateFormData) string
	}{
		{"postgres", "host=db.test&database=sales&sslmode=require", "password", "ssl_mode", "require", func(f views.DataSourceUpdateFormData) string { return f.SSLMode }},
		{"mysql", "host=db.test&database=sales", "password", "port", "3306", func(f views.DataSourceUpdateFormData) string { return f.Port }},
		{"mongodb", "host=db.test&database=sales&auth_database=admin", "password", "auth_database", "admin", func(f views.DataSourceUpdateFormData) string { return f.AuthDatabase }},
		{"ftp", "host=files.test&ftp_base_path=/incoming", "password", "base_path", "/incoming", func(f views.DataSourceUpdateFormData) string { return f.FTPBasePath }},
		{"s3", "bucket=reports&region=eu-west-1&prefix=jan/&endpoint=https://files.test&force_path_style=true&access_key_id=sample&session_token=temp", "secret_access_key", "prefix", "jan/", func(f views.DataSourceUpdateFormData) string { return f.S3Prefix }},
		{"http", "base_url=https://api.test&health_path=/ok&openapi_url=https://api.test/spec&openapi_fetch_timeout_seconds=8", "bearer_token", "openapi_url", "https://api.test/spec", func(f views.DataSourceUpdateFormData) string { return f.OpenAPIURL }},
		{"hubspot", "hubspot_auth_type=private_app", "private_app_token", "timeout_seconds", "15", func(f views.DataSourceUpdateFormData) string { return f.TimeoutSeconds }},
		{"snowflake", "account=demo&warehouse=small&database=sales&schema=public&role=loader&snowflake_auth_type=password&snowflake_select_tables=orders&snowflake_insert_tables=events", "password", "role", "loader", func(f views.DataSourceUpdateFormData) string { return f.Role }},
		{"git", "git_repo_url=https://git.test/org/repo.git&git_default_branch=stable&git_base_path=src", "git_token", "default_branch", "stable", func(f views.DataSourceUpdateFormData) string { return f.GitBranch }},
		{"bigquery", "project_id=demo&location=EU&default_dataset=events&maximum_bytes_billed=5000000000", "", "maximum_bytes_billed", "5000000000", func(f views.DataSourceUpdateFormData) string { return f.MaximumBytesBilled }},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			v, err := url.ParseQuery(tc.fields + "&name=+Reports+&timeout_seconds=15&connect_timeout=12&database_allow_private_hosts=true&allow_private_hosts=true")
			require.NoError(t, err)
			v.Set("type", tc.kind)
			const secret = " fixture-only "
			if tc.secret != "" {
				v.Set(tc.secret, secret)
			}
			if tc.secret == "password" {
				v.Set("username", "tester")
			}
			withDatasourceFormContext(t, v, func(c fiber.Ctx) {
				update, msg := buildUpdateDataSourcePayloadWithPrivateHosts(c, true)
				if !assert.Empty(t, msg) || !assert.NotNil(t, update.Config) {
					return
				}
				assert.Equal(t, new("Reports"), update.Name)
				ds := api.DataSource{Type: api.DataSourceType(tc.kind), Config: api.DataSource_Config(*update.Config)}
				form := dataSourceUpdateFormDataFromDataSource(&ds)
				assert.Equal(t, tc.value, tc.edit(form))
				info := extractConnectionInfo(&ds)
				assert.Contains(t, info.Fields, views.ConnectionInfoField{Key: tc.key, Value: tc.value})
				if tc.kind == "snowflake" {
					assert.Equal(t, new(false), update.ReadOnly)
					assert.Equal(t, "orders\n", form.SnowflakeSelectTables)
					assert.Equal(t, "events\n", form.SnowflakeInsertTables)
				}
				public, err := json.Marshal([]any{update, form, info})
				if err != nil {
					t.Error(err)
					return
				}
				assert.NotContains(t, string(public), "fixture-only")
				rotated, msg := buildUpdateDataSourceCredentialsPayloadForDataSource(c, &ds)
				if tc.kind == "bigquery" {
					assert.Contains(t, msg, "Google OAuth")
					return
				}
				assert.Empty(t, msg)
				created, msg := buildCreateDataSourcePayloadWithPrivateHosts(c, true)
				assert.Empty(t, msg)
				draft, err := toTestDataSourceConnectionPayload(created)
				if err != nil {
					t.Error(err)
					return
				}
				for _, body := range []any{created, draft, rotated} {
					raw, err := json.Marshal(body)
					if err != nil {
						t.Error(err)
						return
					}
					assert.Contains(t, string(raw), `" fixture-only "`)
				}
			})
		})
	}
}

func TestDataSourceConnectorForm_InvalidSettings(t *testing.T) {
	for _, tc := range []struct{ kind, fields, want string }{
		{"postgres", "", "host"},
		{"mysql", "", "host"},
		{"mongodb", "", "host"},
		{"postgres", "host=db&database=x&port=bad", "port"},
		{"mysql", "host=db&database=x&port=bad", "port"},
		{"mongodb", "host=db&database=x&port=bad", "port"},
		{"postgres", "host=db&database=x&connect_timeout=0", "connect timeout"},
		{"mysql", "host=db&database=x&connect_timeout=0", "connect timeout"},
		{"mongodb", "host=db&database=x&connect_timeout=0", "connect timeout"},
		{"ftp", "", "host"},
		{"snowflake", "", "warehouse"},
		{"snowflake", "account=a&warehouse=b&database=c&schema=d&connect_timeout=-1", "timeout"},
		{"s3", "", "region"},
		{"s3", "bucket=b&region=r&timeout_seconds=-1", "timeout"},
		{"http", "", "base URL"},
		{"http", "base_url=https://api.test&timeout_seconds=0", "timeout"},
		{"http", "base_url=https://api.test&openapi_fetch_timeout_seconds=bad", "OpenAPI"},
		{"hubspot", "timeout_seconds=-1", "timeout"},
		{"git", "", "repository URL"},
		{"unknown", "", "unsupported"},
	} {
		t.Run(tc.kind+"/"+tc.want, func(t *testing.T) {
			v, err := url.ParseQuery(tc.fields)
			require.NoError(t, err)
			v.Set("name", "Test")
			v.Set("username", "tester")
			v.Set("password", "example")
			v.Set("type", tc.kind)
			withDatasourceFormContext(t, v, func(c fiber.Ctx) {
				_, msg := buildUpdateDataSourcePayloadWithPrivateHosts(c, false)
				assert.Contains(t, msg, tc.want)
				_, msg = buildCreateDataSourcePayloadWithPrivateHosts(c, false)
				assert.Contains(t, msg, tc.want)
			})
		})
	}
}

func TestDataSourceConnectorForm_MissingRotationCredentials(t *testing.T) {
	for _, kind := range []string{"postgres", "mongodb", "mysql", "ftp", "snowflake", "hubspot", "stripe", "http", "s3", "unknown"} {
		t.Run(kind, func(t *testing.T) {
			withDatasourceFormContext(t, url.Values{"snowflake_auth_type": {"password"}}, func(c fiber.Ctx) {
				_, msg := buildUpdateDataSourceCredentialsPayloadForType(c, api.DataSourceType(kind), "")
				assert.Contains(t, msg, "Validation:")
			})
		})
	}
}

func TestDataSourceConnectorForm_UnreadableConfig(t *testing.T) {
	// A malformed config must not populate settings or invent connection details.
	for _, kind := range []api.DataSourceType{"mysql", "postgres", "mongodb", "ftp", "git", "http", "s3", "snowflake", "hubspot", "bigquery", "google_workspace", "registered", "stripe"} {
		t.Run(string(kind), func(t *testing.T) {
			source := api.DataSource{Name: "Sales", Type: kind}
			require.NoError(t, json.Unmarshal([]byte(`"unreadable"`), &source.Config))
			form := dataSourceUpdateFormDataFromDataSource(&source)
			assert.Equal(t, "Sales", form.Name)
			assert.Equal(t, string(kind), form.Type)
			assert.Empty(t, form.Host)
			assert.Empty(t, form.Port)
			assert.Empty(t, form.Database)
			assert.Empty(t, extractConnectionInfo(&source).Fields)
		})
	}
}

func TestDataSourceConnectorForm_ProviderFeedbackRequiresActiveGrant(t *testing.T) {
	for _, tc := range []struct {
		kind  api.DataSourceType
		label string
	}{
		{"gitlab", "GitLab"}, {"google_workspace", "Google"}, {"stripe", "Stripe"}, {"http", "HTTP API"}, {"bigquery", "BigQuery"},
	} {
		t.Run(tc.label, func(t *testing.T) {
			ds := api.DataSource{Type: tc.kind}
			assert.Empty(t, validatedDataSourceOAuthFeedback("success", &ds))
			assert.Empty(t, validatedDataSourceOAuthFeedback("select_repository", &ds))
			ds.Credential = &api.CredentialMetadata{Kind: api.Oauth2Grant, Status: api.CredentialStatusActive}
			if tc.kind == "gitlab" {
				assert.Equal(t, "warning", validatedDataSourceOAuthFeedback("select_repository", &ds).Kind)
			}
			if tc.kind == "google_workspace" {
				assert.Contains(t, validatedDataSourceOAuthFeedback("success", &ds).Message, "ready for queries")
			}
			ds.IsActive = true
			assert.Empty(t, validatedDataSourceOAuthFeedback("select_repository", &ds))
			assert.Contains(t, validatedDataSourceOAuthFeedback("success", &ds).Message, tc.label)
			if tc.kind != "gitlab" {
				assert.Contains(t, validatedDataSourceOAuthFeedback("denied", &ds).Message, tc.label)
			}
		})
	}
}

func TestDataSourceConnectorForm_SchemaResults(t *testing.T) {
	for _, tc := range []struct{ raw, want string }{
		{`{"schema_type":"document","collections":[{"name":"sales","fields":[{"name":"total","type":"number"}]},{"name":"empty"}]}`, "collection sales\n  - total (number)\ncollection empty\n  (no fields)"},
		{`{"schema_type":"document"}`, "No collections discovered."},
		{`{"schema_type":"sql"}`, "No tables discovered."},
		{`{"schema_type":"object_api"}`, "No objects discovered."},
		{`{"schema_type":"file"}`, "No files discovered."},
		{`{"schema_type":"http"}`, "No OpenAPI spec URL configured."},
	} {
		var schema api.IntrospectSchemaResponse
		require.NoError(t, json.Unmarshal([]byte(tc.raw), &schema))
		_, lines, msg := formatSchemaForDisplay(&schema, nil)
		assert.Empty(t, msg)
		assert.Equal(t, tc.want, strings.Join(lines, "\n"))
	}
	for _, kind := range []string{"sql", "document", "file", "http", "object_api", "future"} {
		source := api.DataSource{SchemaStatus: api.DataSourceSchemaStatusFailed}
		raw := `{"schema_type":"` + kind + `","tables":false,"collections":false,"operations":false,"files":false,"objects":false}`
		require.NoError(t, json.Unmarshal([]byte(raw), &source.Schema))
		panel := dataSourceSchemaPanelData(&source, "")
		assert.NotEmpty(t, panel.Error)
		assert.Empty(t, panel.Lines)
		source.SchemaDiagnostic = &api.DataSourceSchemaDiagnostic{Message: " Saved import failed "}
		assert.Equal(t, "Saved import failed", dataSourceSchemaPanelData(&source, "").Error)
		assert.Equal(t, "Latest failure", dataSourceSchemaPanelData(&source, "Latest failure").Error)
	}
}

func TestDataSourceConnectorForm_ManagedRepositoryDraft(t *testing.T) {
	for _, kind := range []string{"github", "gitlab"} {
		v := url.Values{"type": {kind}, "name": {"Source"}, "git_base_path": {" src "}, kind + "_access_mode": {"write"}}
		withDatasourceFormContext(t, v, func(c fiber.Ctx) {
			_, msg := buildCreateDataSourcePayloadWithPrivateHosts(c, false)
			assert.NotEmpty(t, msg)
		})
		v.Set("github_repository_id", "42")
		v.Set("gitlab_project_id", "43")
		v.Set("managed_provider", "true")
		withDatasourceFormContext(t, v, func(c fiber.Ctx) {
			update, msg := buildUpdateDataSourcePayloadWithPrivateHosts(c, false)
			assert.Empty(t, msg)
			assert.Nil(t, update.Config)
			created, msg := buildCreateDataSourcePayloadWithPrivateHosts(c, false)
			assert.Empty(t, msg)
			_, err := toTestDataSourceConnectionPayload(created)
			if kind == "gitlab" {
				if err == nil {
					t.Error("GitLab drafts must wait for creation")
					return
				}
				project, e := created.AsCreateGitLabDataSourceRequest()
				if e != nil {
					t.Error(e)
					return
				}
				assert.Equal(t, "43", project.Config.ProjectId)
				assert.Equal(t, new("src"), project.Config.BasePath)
				assert.Equal(t, new(false), project.ReadOnly)
			} else {
				if err != nil {
					t.Error(err)
					return
				}
				repo, e := created.AsCreateGitHubDataSourceRequest()
				if e != nil {
					t.Error(e)
					return
				}
				assert.Equal(t, "42", repo.Config.RepositoryId)
				assert.Equal(t, new("src"), repo.Config.BasePath)
				assert.Equal(t, new(false), repo.ReadOnly)
			}
		})
	}
}

func TestDataSourceConnectorForm_InvalidCredentials(t *testing.T) {
	for _, tc := range []struct{ kind, fields, want string }{
		{"stripe", "stripe_mode=unknown", "mode"},
		{"stripe", "stripe_mode=test", "API key"},
		{"git", "git_repo_url=https://git.test/repo&git_auth_type=other", "auth type"},
		{"git", "git_repo_url=git@host:repo&git_auth_type=ssh", "private key"},
		{"git", "git_repo_url=https://%25zz", "URL"},
		{"hubspot", "", "private app token"},
		{"s3", "bucket=b&region=r", "access key"},
		{"http", "base_url=https://api.test&secret_header_name_0=Key", "header"},
		{"snowflake", "account=a&warehouse=b&database=c&schema=d&snowflake_auth_type=other", "authentication"},
	} {
		t.Run(tc.kind+"/"+tc.want, func(t *testing.T) {
			v, err := url.ParseQuery(tc.fields)
			require.NoError(t, err)
			v.Set("name", "Source")
			v.Set("type", tc.kind)
			withDatasourceFormContext(t, v, func(c fiber.Ctx) {
				_, msg := buildCreateDataSourcePayloadWithPrivateHosts(c, false)
				assert.Contains(t, msg, tc.want)
			})
		})
	}
}
