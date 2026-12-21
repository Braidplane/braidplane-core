package http

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/fakes"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

func permittedSourceRequestConfig() testServerConfig {
	return testServerConfig{admissionService: &fakes.AdmissionService{}, authService: fakeAuthService{CanFn: func(context.Context, authorization.Input) (bool, error) { return true, nil }}}
}

func TestRegisteredSourceDescriptorsAndDelegatedConfig(t *testing.T) {
	t.Parallel()
	const id = "example/feed"
	registration := connector.Registration{
		ID: id, Name: "Feed",
		Config: []connector.Field{{Key: "dataset", Label: "Dataset", Type: connector.FieldString, Required: true}},
		Token:  []connector.Field{{Key: "token", Label: "Token", Type: connector.FieldString, Required: true}},
		Operations: []connector.ReadOperation{{
			Key: "list", Label: "List",
			Fields:  []connector.Field{{Key: "limit", Label: "Limit", Type: connector.FieldInteger}},
			Columns: []connector.Field{{Key: "id", Label: "Identifier", Type: connector.FieldString}},
		}},
		New: func(context.Context, json.RawMessage, json.RawMessage) (connector.ReadAdapter, error) {
			panic("reading descriptors must not open a connector")
		},
	}
	registry, err := connector.NewRegistry([]string{id}, nil, registration)
	require.NoError(t, err)
	s := new(server).WithConnectorRegistry(registry)
	var feed api.ConnectorDescriptor
	for _, d := range s.listConnectorDescriptors().Connectors {
		if d.Id == id {
			feed = d
		}
	}
	require.Equal(t, "Feed", feed.Name)
	require.NotNil(t, feed.Config)
	require.Len(t, *feed.Config, 1)
	require.Equal(t, "dataset", (*feed.Config)[0].Key)
	require.Len(t, feed.Methods, 1)
	require.NotNil(t, feed.Methods[0].Secrets)
	require.Len(t, *feed.Methods[0].Secrets, 1)
	require.True(t, (*feed.Methods[0].Secrets)[0].Required)
	require.NotNil(t, feed.Operations)
	require.Len(t, *feed.Operations, 1)
	op := (*feed.Operations)[0]
	require.Equal(t, "list", op.Key)
	require.NotNil(t, op.Fields)
	require.Len(t, *op.Fields, 1)
	require.NotNil(t, op.Columns)
	require.Len(t, *op.Columns, 1)
	require.Equal(t, "limit", (*op.Fields)[0].Key)
	require.Equal(t, "id", (*op.Columns)[0].Key)

	source := &datasourcessvc.DataSource{Type: id, Config: json.RawMessage(`{"dataset":"fixture"}`)}
	standard, err := dataSourceReadResponse(t.Context(), source, registry)
	require.NoError(t, err)
	fields, err := standard.Config.AsRegisteredConnectorConfig()
	require.NoError(t, err)
	require.Equal(t, "fixture", fields.RegisteredFields["dataset"])
	ctx := authorization.WithDelegatedPrincipal(t.Context(), authorization.DelegatedPrincipal{Organization: "tenant", User: "member", PrincipalID: "member:1"}, nil, func(context.Context, postgres.DBTX) error { return nil })
	delegated, err := dataSourceReadResponse(ctx, source, registry)
	require.NoError(t, err)
	require.Equal(t, new(id), delegated.ConnectorId)
	fields, err = delegated.Config.AsRegisteredConnectorConfig()
	require.NoError(t, err)
	require.Equal(t, map[string]any{}, fields.RegisteredFields)
	require.JSONEq(t, `{"dataset":"fixture"}`, string(source.Config))
}

func TestSourceReferencesDistinguishRegisteredAndBuiltinTypes(t *testing.T) {
	t.Parallel()
	req := api.NewDataSourceRef{ConnectorId: new("example/feed"), RequiredCapabilities: []api.DataSourceRefCapability{"pipeline_source"}}
	ref, err := newDataSourceRefFromAPI(req)
	require.NoError(t, err)
	require.Equal(t, model.DataSourceType("example/feed"), ref.DataSourceType)
	mapped := dataSourceRefToAPI(&model.DataSourceRef{DataSourceType: ref.DataSourceType, RequiredCapabilities: ref.RequiredCapabilities})
	require.Equal(t, new(api.DataSourceTypeRegistered), mapped.DataSourceType)
	require.Equal(t, req.ConnectorId, mapped.ConnectorId)
	require.Equal(t, req.RequiredCapabilities, mapped.RequiredCapabilities)
	require.Nil(t, dataSourceRefToAPI(&model.DataSourceRef{}).DataSourceType)
	require.Empty(t, dataSourceRefToAPI(nil))
	require.Empty(t, dataSourceBindingToAPI(nil))
	for _, invalid := range []api.NewDataSourceRef{
		{ConnectorId: req.ConnectorId, DataSourceType: new(api.DataSourceType("mysql"))},
		{ConnectorId: new("postgres")},
		{},
		{ConnectorId: req.ConnectorId, Slug: new("bad slug")},
	} {
		invalid.RequiredCapabilities = req.RequiredCapabilities
		_, err := newDataSourceRefFromAPI(invalid)
		require.Error(t, err)
	}
	_, err = updateDataSourceRefFromAPI(api.UpdateDataSourceRef{RequiredCapabilities: req.RequiredCapabilities})
	require.ErrorContains(t, err, "Invalid data source ref request")
}

func TestSourceCreateAndConnectionTestPayloadParity(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"mysql", "bigquery", "snowflake", "http", "mongodb", "ftp", "git", "github", "gitlab"} {
		t.Run(kind, func(t *testing.T) {
			raw := []byte(fmt.Sprintf(`{"type":%q,"name":"Fixture","slug":"fixture","read_only":true,"config":{},"credentials":{}}`, kind))
			var create api.CreateDataSourceBody
			var test api.TestDataSourceConnectionBody
			require.NoError(t, json.Unmarshal(raw, &create))
			require.NoError(t, json.Unmarshal(raw, &test))
			saved, err := createDataSourcePayloadFromBody(create, false)
			require.NoError(t, err)
			probe, err := testDataSourceConnectionPayloadFromBody(test, false)
			require.NoError(t, err)
			require.Equal(t, model.DataSourceType(kind), saved.Type)
			require.Equal(t, new("fixture"), saved.Slug)
			require.True(t, saved.ReadOnly)
			require.Equal(t, saved.Type, probe.Type)
			require.Equal(t, saved.Config, probe.Config)
			require.Equal(t, saved.Credentials, probe.Credentials)
		})
	}
}

func TestRegisteredSourceEditsUnwrapOnlyDeclaredFields(t *testing.T) {
	t.Parallel()
	cfg := permittedSourceRequestConfig()
	ds := &datasourcessvc.DataSource{Type: "example/feed", Slug: "feed"}
	var config *datasourcessvc.UpdateParams
	var secrets *datasourcessvc.UpdateCredentialsParams
	cfg.datasourcesService = &fakeDataSourcesService{
		FindBySlugFn: func(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.DataSource, error) { return ds, nil },
		UpdateFn: func(_ context.Context, _, _ slug.Slug, _ model.EventActor, p *datasourcessvc.UpdateParams) (*datasourcessvc.DataSource, error) {
			config = p
			return ds, nil
		},
		UpdateCredentialsFn: func(_ context.Context, _, _ slug.Slug, _ model.EventActor, p *datasourcessvc.UpdateCredentialsParams) (*datasourcessvc.DataSource, error) {
			secrets = p
			return ds, nil
		},
	}
	app, store := newTestApp(t, cfg)
	for _, tc := range []struct {
		path, body string
		status     int
	}{
		{"", `{"config":{"registered_fields":{"dataset":"sample"},"other":true}}`, 400},
		{"/credentials", `{"credentials":{"registered_secrets":null}}`, 400},
		{"", `{"config":{"registered_fields":{"dataset":"sample"}},"read_only":true}`, 200},
		{"/credentials", `{"credentials":{"registered_secrets":{"token":"fixture-only"}}}`, 200},
	} {
		resp := authenticatedRequest(t, app, store, "alice", jsonRequest(t, http.MethodPatch, "/organizations/acme/data-sources/feed"+tc.path, json.RawMessage(tc.body)))
		defer func() { _ = resp.Body.Close() }()
		body := parseResponse[json.RawMessage](t, resp)
		require.Equal(t, tc.status, resp.StatusCode, string(body))
		require.NotContains(t, string(body), "fixture-only")
		if tc.status == 400 {
			require.Nil(t, config)
			require.Nil(t, secrets)
		}
	}
	require.NotNil(t, config)
	require.True(t, config.RegisteredConfig)
	require.True(t, config.ReadOnlySet)
	require.True(t, config.ReadOnly)
	require.JSONEq(t, `{"dataset":"sample"}`, string(config.ConfigJSON))
	require.NotNil(t, secrets)
	require.Equal(t, map[string]any{"token": "fixture-only"}, secrets.Credentials)
}

func TestSourceHandlersRejectMalformedRequestBodies(t *testing.T) {
	t.Parallel()
	app, store := newTestApp(t, permittedSourceRequestConfig())
	const refs = "/projects/etl/pipelines/load/data-source-refs"
	for _, tc := range []struct{ method, path, body string }{
		{"POST", "/data-sources", `{"connector_id":"mysql"}`},
		{"POST", "/data-sources", `{"type":"mysql","slug":"bad slug"}`},
		{"POST", "/data-sources", `{"type":"http","credentials":{"secret_headers":{"Bad Header":"fixture"}}}`},
		{"POST", "/data-sources/test-connection", `{"connector_id":"example/feed","config":{"registered_fields":{}}}`},
		{"POST", "/data-sources/test-connection", `{"type":"http","credentials":{"secret_headers":{"Bad Header":"fixture"}}}`},
		{"POST", "/data-sources/test-connection", `{"type":"not-supported"}`},
		{"PUT", "/data-sources/feed/provider-repository", `[]`},
		{"PUT", "/data-sources/feed/provider-repository", `{"repository_id":[]}`},
		{"POST", "/data-sources/feed/queries/query/execute", `[]`},
		{"POST", "/data-sources/feed/google-workspace/files/verify", `[]`},
		{"POST", "/provider-connectors/gitlab/data-source-installs", `[]`},
		{"POST", "/provider-connectors/gitlab/data-source-installs", `{"type":"hubspot"}`},
		{"POST", "/provider-connectors/gitlab/data-source-installs", `{"type":"gitlab","slug":"bad slug"}`},
		{"POST", "/provider-connectors/gitlab/installs", `{"intent":"rotate_grant"}`},
		{"GET", "/projects/etl/contracts/orders/revisions/INVALID", `{}`},
		{"GET", "/projects/etl/contracts/orders/revisions/INVALID/inspection", `{}`},
		{"POST", "/provider-connectors/gitlab/installs", `[]`},
		{"POST", "/provider-connectors/gitlab/installs", `{"intent":"create"}`},
		{"POST", "/provider-connectors/gitlab/installs", `{"intent":"rotate_grant","data_source_slug":"bad slug"}`},
		{"POST", refs, `[]`},
		{"PUT", refs + "/feed", `[]`},
		{"PUT", "/projects/etl/pipelines/load/environments/prod/data-source-bindings/feed", `[]`},
		{"PUT", "/projects/etl/pipelines/load/environments/prod/data-source-bindings/feed", `{"data_source_slug":"bad slug"}`},
		{"PUT", "/projects/etl/contracts/orders", `{"unknown":true}`},
		{"POST", "/projects/etl/contracts/import", `{"unknown":true}`},
	} {
		t.Run(tc.path+"/"+tc.body, func(t *testing.T) {
			resp := authenticatedRequest(t, app, store, "alice", jsonRequest(t, tc.method, "/organizations/acme"+tc.path, json.RawMessage(tc.body)))
			defer func() { _ = resp.Body.Close() }()
			body := parseResponse[apierror.ErrorResponse](t, resp)
			require.Equal(t, 400, resp.StatusCode, tc.body)
			require.NotNil(t, body.Error)
			require.Equal(t, apierror.CodeValidationFailed, body.Error.Code)
		})
	}
}

func TestWorkspaceGrantRotationRestrictsAccessMode(t *testing.T) {
	t.Parallel()
	cfg := permittedSourceRequestConfig()
	cfg.datasourcesService = &fakeDataSourcesService{FindBySlugFn: func(context.Context, slug.Slug, slug.Slug) (*datasourcessvc.DataSource, error) {
		return &datasourcessvc.DataSource{Type: model.DataSourceTypeGoogleWorkspace, ReadOnly: true}, nil
	}}
	var calls []credentialssvc.RotateParams
	cfg.credentialsService = &fakeCredentialsService{RotateFn: func(_ context.Context, p credentialssvc.RotateParams) (credentialssvc.ProviderConnectorInstall, error) {
		calls = append(calls, p)
		return credentialssvc.ProviderConnectorInstall{Provider: "google_workspace", Intent: credentialssvc.OAuthInstallIntentRotate}, nil
	}}
	app, store := newTestApp(t, cfg)
	for _, suffix := range []string{"?access_mode=all_files", "", "?access_mode=selected_files"} {
		resp := authenticatedRequest(t, app, store, "alice", jsonRequest(t, http.MethodPost, "/organizations/acme/data-sources/sheet/provider-grant/rotate"+suffix, nil))
		if suffix == "?access_mode=all_files" {
			require.Equal(t, 400, resp.StatusCode)
			assertErrorResponse(t, resp, apierror.ValidationFailed("Workspace access_mode must be selected_files"))
			require.Empty(t, calls)
			continue
		}
		require.Equal(t, 201, resp.StatusCode)
		require.NoError(t, resp.Body.Close())
	}
	require.Len(t, calls, 2)
	for _, p := range calls {
		require.Equal(t, "selected_files", p.AccessMode)
		require.False(t, p.IncludeWriteScopes)
		require.Equal(t, dataSourceCredentialOwner("acme", "sheet"), p.Owner)
	}
}

func TestSourceCredentialUnionValidation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		raw   string
		valid bool
	}{
		{`{"secret_headers":{"X-Feed":"example"}}`, true},
		{`{"secret_headers":42}`, false},
		{`{"secret_headers":{"Bad Header":"example"}}`, false},
	} {
		var union api.DataSourceCredentials
		require.NoError(t, json.Unmarshal([]byte(tc.raw), &union))
		err := validateCredentialsByType(model.DataSourceTypeHTTP, union)
		if tc.valid {
			require.NoError(t, err)
		} else {
			require.Error(t, err)
		}
	}
	require.Error(t, validateCredentialsByType(model.DataSourceTypeHTTP, api.GitCredentials{}))
	require.Error(t, validateCredentialsByType(model.DataSourceTypeSnowflake, []string{"invalid"}))
}

func TestSourceSchemaFallbackAndImportStatus(t *testing.T) {
	t.Parallel()
	unknown := dataSourceToHTTP(&datasourcessvc.DataSource{Type: "retired", Config: json.RawMessage(`{}`)})
	require.Equal(t, api.DataSourceSchemaStatusFailed, unknown.SchemaStatus)
	require.NotNil(t, unknown.SchemaDiagnostic)
	require.Equal(t, api.DataSourceSchemaStatusNotImported, schemaImportResultToHTTP(nil).SchemaStatus)
	ready := schemaImportResultToHTTP(&datasourcessvc.SchemaImportResult{Status: model.DataSourceSchemaImportStatusReady, DataSourceSlug: "feed"})
	require.Equal(t, api.DataSourceSchemaStatusReady, ready.SchemaStatus)
	require.Equal(t, "feed", ready.DataSourceSlug)
}
