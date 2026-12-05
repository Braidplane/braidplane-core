package backend

import (
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

type MCPOAuthConfig struct {
	Enabled bool                   `toml:"enabled" env:"MCP_OAUTH_ENABLED" flag:"mcp-oauth-enabled" desc:"Enable MCP and its deployment-local OAuth issuer"`
	Clients []MCPOAuthClientConfig `toml:"clients"`
}

type MCPOAuthClientConfig struct {
	ID           string   `toml:"id"`
	Name         string   `toml:"name"`
	RedirectURIs []string `toml:"redirect_uris"`
}

// MCPOAuthURLs derives the issuer and resource from the configured browser origin.
func (c *Config) MCPOAuthURLs() (issuer, resource string, err error) {
	if !c.MCPOAuth.Enabled {
		return "", "", nil
	}
	if !c.Session.CookieSecure {
		return "", "", xerror.ValidationFailed().Detail("mcp_oauth requires session.cookie_secure")
	}
	authority, ok := httpsecurity.MCPOAuthAuthority(c.FrontendURL)
	if !ok {
		return "", "", xerror.ValidationFailed().Detail("mcp_oauth requires frontend_url to be an HTTPS origin")
	}
	origin := "https://" + authority
	return origin + httpsecurity.MCPIssuerPath, origin + httpsecurity.MCPResourcePath, nil
}
