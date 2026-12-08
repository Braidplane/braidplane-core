package http

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/stretchr/testify/require"
)

func TestDelegatedDataSourceConfigUsesPublicConnectorShapes(t *testing.T) {
	for _, tc := range []struct {
		kind  model.DataSourceType
		input string
		want  string
	}{
		{
			model.DataSourceTypePostgres,
			`{"host":"[fe80::1%legacy-zone]","port":5432,"database":"app","password":"legacy-secret"}`,
			`{"host":"fe80::1","port":5432,"database":"app"}`,
		},
		{
			model.DataSourceTypeMySQL,
			`{"host":"mysql.example.test","port":3306,"database":"app","dsn":"legacy-secret"}`,
			`{"host":"mysql.example.test","port":3306,"database":"app"}`,
		},
		{
			model.DataSourceTypeMongoDB,
			`{"host":"db.example.test","port":27017,"database":"app","password":"legacy-secret"}`,
			`{"host":"db.example.test","port":27017,"database":"app"}`,
		},
		{
			model.DataSourceTypeFTP,
			`{"host":"files.example.test","port":21,"base_path":"/imports","password":"legacy-secret"}`,
			`{"host":"files.example.test","port":21,"base_path":"/imports"}`,
		},
		{
			model.DataSourceTypeBigQuery,
			`{"project_id":"fixture","default_dataset":"app","private_key":"legacy-secret"}`,
			`{"project_id":"fixture","default_dataset":"app"}`,
		},
		{
			model.DataSourceTypeSnowflake,
			`{"account":"fixture","warehouse":"WH","database":"DB","schema":"APP","token":"legacy-secret","wif_objects":[{"name":"ORDERS","privilege":"SELECT","extra":"legacy-secret"}]}`,
			`{"account":"fixture","warehouse":"WH","database":"DB","schema":"APP","wif_objects":[{"name":"ORDERS","privilege":"SELECT"}]}`,
		},
		{
			model.DataSourceTypeHTTP,
			`{"base_url":"https://user:legacy-secret@api.example.test/v1?api_key=fixture","openapi_url":"https://api.example.test/openapi#fragment","health_path":"/health?token=fixture","secret_headers":{"Authorization":"legacy-secret"}}`,
			`{"base_url":"https://api.example.test/v1","openapi_url":"https://api.example.test/openapi","health_path":"/health"}`,
		},
		{
			model.DataSourceTypeHubSpot,
			`{"timeout_seconds":10,"token":"legacy-secret"}`,
			`{"timeout_seconds":10}`,
		},
		{
			model.DataSourceTypeS3,
			`{"endpoint":"https://files.example.test/?signature=fixture","bucket":"fixtures","region":"local","secret_access_key":"legacy-secret"}`,
			`{"endpoint":"https://files.example.test/","bucket":"fixtures","region":"local"}`,
		},
		{
			model.DataSourceTypeGoogleWorkspace,
			`{"access_mode":"selected_files","refresh_token":"legacy-secret"}`,
			`{"access_mode":"selected_files"}`,
		},
		{
			model.DataSourceTypeStripe,
			`{"mode":"test","api_key":"legacy-secret"}`,
			`{"mode":"test"}`,
		},
		{
			model.DataSourceTypeGit,
			`{"repo_url":"https://user:legacy-secret@git.example.test/acme/app.git","default_branch":"main"}`,
			`{"repo_url":"https://git.example.test/acme/app.git","default_branch":"main"}`,
		},
		{
			model.DataSourceTypeGithub,
			`{"base_path":"pipelines","repo_url":"https://legacy-secret@git.example.test/acme/app.git","repository":{"id":"42","name":"app","full_name":"acme/app","web_url":"https://git.example.test/acme/app?token=fixture","native_url":"legacy-secret"}}`,
			`{"base_path":"pipelines","repository":{"id":"42","name":"app","full_name":"acme/app","web_url":"https://git.example.test/acme/app"}}`,
		},
		{
			model.DataSourceTypeGitlab,
			`{"token":"legacy-secret"}`,
			`{"repo_url":""}`,
		},
	} {
		t.Run(tc.kind.String(), func(t *testing.T) {
			config, err := delegatedDataSourceConfig(tc.kind, []byte(tc.input))
			require.NoError(t, err)
			require.JSONEq(t, tc.want, string(config))
		})
	}
}

func TestDelegatedDataSourceConfigFailsClosedOnUnknownOrInvalidShape(t *testing.T) {
	for _, tc := range []struct {
		kind  model.DataSourceType
		input string
	}{
		{model.DataSourceTypeUnknown, `{"host":"legacy-secret"}`},
		{model.DataSourceTypePostgres, `{"host":["legacy-secret"]}`},
		{model.DataSourceTypeMongoDB, `{"host":"mongodb://user:legacy-secret@db.example.test","port":27017,"database":"app"}`},
		{model.DataSourceTypeHTTP, `{"base_url":"/legacy-secret"}`},
	} {
		config, err := delegatedDataSourceConfig(tc.kind, []byte(tc.input))
		require.Error(t, err)
		require.NotContains(t, err.Error(), "legacy-secret")
		require.Empty(t, config)
	}
}

func TestDelegatedDataSourceReadRetainsStatusWithoutRawDiagnostics(t *testing.T) {
	source := &datasourcessvc.DataSource{
		Type:      model.DataSourceTypeHTTP,
		Config:    []byte(`{"base_url":"https://api.example.test"}`),
		TestError: new("legacy diagnostic"),
		SchemaImportDiagnostic: &datasourcessvc.SchemaImportDiagnostic{
			Code: "IMPORT_FAILED", Message: "legacy import diagnostic",
		},
		Credential: &credentialssvc.CredentialMetadata{
			Kind: credentialssvc.CredentialKindOAuth2Grant, Status: credentialssvc.CredentialStatusActive,
			OAuth: credentialssvc.CredentialOAuthMetadata{
				Provider: "http", FailureCode: "invalid_grant", FailureMessage: "legacy provider diagnostic",
			},
		},
	}
	ctx := authorization.WithDelegatedPrincipal(t.Context(),
		authorization.DelegatedPrincipal{Organization: "tenant", User: "member", PrincipalID: "member:1"},
		nil, func(context.Context, postgres.DBTX) error { return nil })
	delegated, err := dataSourceReadResponse(ctx, source)
	require.NoError(t, err)
	require.NotNil(t, delegated.TestError)
	require.Equal(t, "Connection test failed.", *delegated.TestError)
	require.Nil(t, delegated.SchemaDiagnostic)
	require.Equal(t, "invalid_grant", *delegated.Credential.Oauth.FailureCode)
	require.Nil(t, delegated.Credential.Oauth.FailureMessage)

	standard, err := dataSourceReadResponse(t.Context(), source)
	require.NoError(t, err)
	require.Equal(t, "legacy diagnostic", *standard.TestError)
	require.Equal(t, "legacy import diagnostic", standard.SchemaDiagnostic.Message)
	require.Equal(t, "legacy provider diagnostic", *standard.Credential.Oauth.FailureMessage)
}

func TestDelegatedDataSourceReadOmitsCachedSchemaDiagnostics(t *testing.T) {
	const diagnostic = "legacy cached diagnostic"
	for _, tc := range []struct {
		source   datasourcessvc.DataSource
		metadata string
	}{
		{datasourcessvc.DataSource{
			Type:   model.DataSourceTypeHTTP,
			Config: []byte(`{"base_url":"https://api.example.test"}`),
			Schema: datasourcessvc.Schema[datasourcessvc.HTTPSchemaPayload]{
				Payload: datasourcessvc.HTTPSchemaPayload{Operations: []datasourcessvc.SchemaOperation{
					{ID: "listOrders", Method: "GET", Path: "/orders", Diagnostics: []string{diagnostic}},
				}},
			},
		}, "listOrders"},
		{datasourcessvc.DataSource{
			Type:   model.DataSourceTypeFTP,
			Config: []byte(`{"host":"files.example.test","port":21}`),
			Schema: datasourcessvc.Schema[datasourcessvc.FileSchemaPayload]{
				Type: "ftp",
				Payload: datasourcessvc.FileSchemaPayload{
					Files:       []datasourcessvc.SchemaFile{{Name: "orders.csv"}},
					Diagnostics: []datasourcessvc.SchemaFileDiagnostic{{Message: diagnostic}},
				},
			},
		}, "orders.csv"},
	} {
		t.Run(tc.source.Type.String(), func(t *testing.T) {
			ctx := t.Context()
			delegatedCtx := authorization.WithDelegatedPrincipal(ctx,
				authorization.DelegatedPrincipal{Organization: "tenant", User: "member", PrincipalID: "member:1"},
				nil, func(context.Context, postgres.DBTX) error { return nil })
			delegated, err := dataSourceReadResponse(delegatedCtx, &tc.source)
			require.NoError(t, err)
			data, err := delegated.Schema.MarshalJSON()
			require.NoError(t, err)
			require.Contains(t, string(data), tc.metadata)
			require.NotContains(t, string(data), diagnostic)

			native, err := dataSourceReadResponse(ctx, &tc.source)
			require.NoError(t, err)
			data, err = native.Schema.MarshalJSON()
			require.NoError(t, err)
			require.Contains(t, string(data), diagnostic)
		})
	}
}

func TestBoundedMCPDataSourceOmitsOversizedRepositorySchema(t *testing.T) {
	response := api.DataSource{Slug: "verified-source", IsActive: true, Type: "gitlab"}
	require.NoError(t, response.Schema.FromFileSchemaResponse(api.FileSchemaResponse{
		Type: "gitlab", Files: []api.FileInfo{{Name: strings.Repeat("x", mcpMaxToolResultBytes)}},
	}))
	result, err := boundedMCPDataSource(response)
	require.NoError(t, err)
	payload, err := json.Marshal(result)
	require.NoError(t, err)
	require.LessOrEqual(t, len(payload), mcpMaxToolResultBytes)
	require.Contains(t, string(payload), `"slug":"verified-source"`)
	require.Contains(t, string(payload), `"is_active":true`)
	require.Contains(t, string(payload), `"schema_included":false`)
}
