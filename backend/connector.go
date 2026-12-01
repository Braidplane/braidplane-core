// Package backend composes reusable Community backend components.
package backend

import (
	"context"
	"log/slog"
	"net/netip"
	"strings"

	backendconfig "github.com/Braidplane/braidplane-core/config/backend"
	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/snowflakewif"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/snowflakewifsvc"
)

// NewConnectorFactory applies provider defaults before distribution-owned transport and tracing adapters.
func NewConnectorFactory(cfg *backendconfig.Config, txm postgres.TransactionManager) connector.NewConnectorFunc {
	private := cfg.PrivatePostgres
	if err := private.Validate(cfg.Deployment.Profile); err != nil {
		return func(context.Context, model.DataSourceType, []byte, []byte) (connector.Connector, error) {
			return nil, err
		}
	}

	base := connector.NewConnectorWithHubSpotDefaults(
		connector.NewConnector,
		connector.HubSpotDefaults{
			BaseURL:           cfg.HubSpot.BaseURL,
			AllowPrivateHosts: cfg.HubSpot.AllowPrivateHosts,
		},
	)
	base = connector.NewConnectorWithBigQueryDefaults(
		base,
		connector.BigQueryDefaults{
			BaseURL:           cfg.BigQuery.BaseURL,
			TokenURL:          cfg.BigQuery.TokenURL,
			AllowPrivateHosts: cfg.BigQuery.AllowPrivateHosts,
		},
	)
	if cfg.Snowflake.WIFSocketPath != "" {
		slog.Info("customer Snowflake workload identity configured")
	}
	var resolveWIF func(context.Context, slug.Slug, slug.Slug, string) (snowflakewif.Identity, error)
	if cfg.Snowflake.WIFIssuer != "" {
		resolveWIF = func(ctx context.Context, org, ds slug.Slug, account string) (snowflakewif.Identity, error) {
			return snowflakewifsvc.Resolve(ctx, txm, cfg.Snowflake.WIFIssuer, org, ds, account)
		}
	}
	base = connector.NewConnectorWithSnowflakeDefaults(base, connector.SnowflakeDefaults{
		WIFResolve:    resolveWIF,
		WIFSocketPath: cfg.Snowflake.WIFSocketPath,
	})
	if private.Address != "" {
		base = connector.NewConnectorWithPrivatePostgres(base, connector.PrivatePostgresEndpoint{
			OrganizationSlug: slug.FromString(private.Organization), SourceSlug: slug.FromString(private.Source),
			Host: private.Host, Address: netip.MustParseAddrPort(private.Address), MaxConns: 1,
		})
	}

	return base
}

func newConnectorRegistry(cfg *backendconfig.Config, distribution Distribution) (*connector.Registry, error) {
	var registrations []connector.Registration
	if extension, ok := distribution.(ConnectorDistribution); ok {
		registrations = extension.ConnectorRegistrations()
	}
	userCredential := connector.Availability{Code: connector.Available}
	blockedToken := userCredential
	if cfg.HubSpot.DisablePrivateAppTokens {
		blockedToken = connector.Availability{
			Code: connector.OperatorDisabled, Reason: "The operator disabled HubSpot private app tokens.",
			Action: "Ask the operator to allow private app tokens or configure OAuth.",
		}
	}
	oauth := func(ready bool) connector.ConnectionMethod {
		method := connector.ConnectionMethod{ID: connector.MethodOAuth, Name: "Connect with OAuth", Availability: userCredential}
		if !ready {
			method.Availability = connector.Availability{
				Code: connector.MissingSetup, Reason: "The operator has not configured OAuth.",
				Action: "Ask the operator to configure the provider OAuth app.",
			}
		}
		return method
	}
	stripeOAuth := false
	for _, app := range cfg.Stripe.Apps() {
		stripeOAuth = stripeOAuth || app.Enabled()
	}
	methods := map[model.DataSourceType][]connector.ConnectionMethod{
		model.DataSourceTypeHubSpot: {
			{ID: connector.MethodToken, Availability: blockedToken},
			oauth(strings.TrimSpace(cfg.HubSpot.OAuthClientID) != ""),
		},
		model.DataSourceTypeBigQuery: {
			{ID: connector.MethodCredentials, Name: "Service account", Availability: userCredential},
			oauth(strings.TrimSpace(cfg.BigQuery.OAuthClientID) != ""),
		},
		model.DataSourceTypeGoogleWorkspace: {oauth(strings.TrimSpace(cfg.GoogleWorkspace.OAuthClientID) != "")},
		model.DataSourceTypeStripe: {
			{ID: connector.MethodCredentials, Name: "Restricted key", Availability: userCredential},
			oauth(stripeOAuth),
		},
		model.DataSourceTypeHTTP: {
			{ID: connector.MethodCredentials, Name: "HTTP credentials", Availability: userCredential},
			oauth(cfg.HTTPOAuth.OAuthRedirectURI != ""),
		},
	}
	return connector.NewRegistry(cfg.Connectors.Enabled, methods, registrations...)
}
