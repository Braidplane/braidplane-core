package http

import (
	"context"
	"encoding/json"
	"net/netip"
	"net/url"
	"slices"
	"strings"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/connector"
	gitconnector "github.com/Braidplane/braidplane-core/connector/git"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/ptr"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

func dataSourceReadResponse(ctx context.Context, source *datasourcessvc.DataSource, registries ...*connector.Registry) (api.DataSource, error) {
	if authorization.DelegatedSource(ctx) == "" {
		return dataSourceToHTTP(source, registries...), nil
	}
	config, err := delegatedDataSourceConfig(source.Type, source.Config)
	if err != nil {
		return api.DataSource{}, err
	}
	safe := *source
	safe.Config = config
	safe.SchemaImportDiagnostic = nil
	safe.Schema = delegatedDataSourceSchema(safe.Schema)
	if safe.TestError != nil {
		safe.TestError = new("Connection test failed.")
	}
	response := dataSourceToHTTP(&safe, registries...)
	if safe.Type.IsCustom() {
		_ = response.Config.FromRegisteredConnectorConfig(api.RegisteredConnectorConfig{RegisteredFields: map[string]any{}})
	}
	if response.Credential != nil && response.Credential.Oauth != nil {
		response.Credential.Oauth.FailureMessage = nil
	}
	return response, nil
}

func delegatedDataSourceSchema(result datasourcessvc.SchemaResult) datasourcessvc.SchemaResult {
	switch schema := result.(type) {
	case datasourcessvc.Schema[datasourcessvc.HTTPSchemaPayload]:
		schema.Payload.Operations = slices.Clone(schema.Payload.Operations)
		for i := range schema.Payload.Operations {
			schema.Payload.Operations[i].Diagnostics = nil
		}
		return schema
	case datasourcessvc.Schema[datasourcessvc.FileSchemaPayload]:
		schema.Payload.Diagnostics = nil
		return schema
	default:
		return result
	}
}

func delegatedDataSourceConfig(kind model.DataSourceType, raw json.RawMessage) (json.RawMessage, error) {
	if kind.IsCustom() {
		return json.RawMessage(`{}`), nil
	}

	unavailable := xerror.Unexpected().Detail("data source read configuration is unavailable")
	var config any
	switch kind {
	case model.DataSourceTypePostgres:
		config = new(api.PostgresConfig)
	case model.DataSourceTypeMySQL:
		config = new(api.MySQLConfig)
	case model.DataSourceTypeMongoDB:
		config = new(api.MongoDBConfig)
	case model.DataSourceTypeFTP:
		config = new(api.FTPConfig)
	case model.DataSourceTypeBigQuery:
		config = new(api.BigQueryConfig)
	case model.DataSourceTypeSnowflake:
		config = new(api.SnowflakeConfig)
	case model.DataSourceTypeHTTP:
		config = new(api.HTTPConfig)
	case model.DataSourceTypeHubSpot:
		config = new(api.HubSpotConfig)
	case model.DataSourceTypeS3:
		config = new(api.S3Config)
	case model.DataSourceTypeGoogleWorkspace:
		config = new(api.GoogleWorkspaceConfig)
	case model.DataSourceTypeStripe:
		config = new(api.StripeConfig)
	case model.DataSourceTypeGit, model.DataSourceTypeGithub, model.DataSourceTypeGitlab:
		config = new(dataSourceGitReadConfig)
	default:
		return nil, unavailable
	}
	// Decode through the API projection so legacy and runtime-only fields are discarded.
	if err := json.Unmarshal(raw, config); err != nil {
		return nil, unavailable
	}
	var host *string
	switch typed := config.(type) {
	case *api.PostgresConfig:
		host = &typed.Host
	case *api.MySQLConfig:
		host = &typed.Host
	case *api.MongoDBConfig:
		host = &typed.Host
	case *api.FTPConfig:
		host = &typed.Host
	case *api.HTTPConfig:
		typed.BaseUrl = dataSourceDisplayURL(typed.BaseUrl)
		if typed.BaseUrl == "" {
			return nil, unavailable
		}
		typed.OpenapiUrl = optionalString(dataSourceDisplayURL(ptr.Value(typed.OpenapiUrl)))
		path, err := url.Parse(ptr.Value(typed.HealthPath))
		typed.HealthPath = nil
		if err == nil && !path.IsAbs() && path.Host == "" {
			typed.HealthPath = optionalString(path.EscapedPath())
		}
	case *api.S3Config:
		typed.Endpoint = optionalString(dataSourceDisplayURL(ptr.Value(typed.Endpoint)))
	case *dataSourceGitReadConfig:
		if kind != model.DataSourceTypeGit && typed.Repository != nil && typed.Repository.Id != "" {
			typed.Repository.WebUrl = dataSourceDisplayURL(typed.Repository.WebUrl)
			config = api.ProviderGitConfig{BasePath: typed.BasePath, Repository: *typed.Repository}
		} else {
			typed.RepoUrl = gitconnector.PublicRepoURL(typed.RepoUrl)
			config = typed.GitConfig
		}
	}
	if host != nil {
		*host = dataSourceDisplayHost(*host)
		if *host == "" {
			return nil, unavailable
		}
	}
	projected, err := json.Marshal(config)
	if err != nil {
		return nil, unavailable
	}
	return projected, nil
}

type dataSourceGitReadConfig struct {
	api.GitConfig
	Repository *api.ProviderRepository `json:"repository"`
}

func dataSourceDisplayHost(host string) string {
	if address, err := netip.ParseAddr(strings.TrimSuffix(strings.TrimPrefix(host, "["), "]")); err == nil {
		return address.WithZone("").String()
	}
	if strings.ContainsAny(host, ":@/?#\\% \t\r\n") {
		return ""
	}
	return host
}

func dataSourceDisplayURL(raw string) string {
	display, err := url.Parse(raw)
	if err != nil || display.Hostname() == "" || (display.Scheme != "https" && display.Scheme != "http") {
		return ""
	}
	display.User = nil
	display.RawQuery, display.Fragment, display.RawFragment = "", "", ""
	display.ForceQuery = false
	return display.String()
}
