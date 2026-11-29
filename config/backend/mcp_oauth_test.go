package backend

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMCPOAuthURLs(t *testing.T) {
	t.Parallel()

	cfg := Config{FrontendURL: "http://127.0.0.1:3002"}
	issuer, resource, err := cfg.MCPOAuthURLs()
	require.NoError(t, err)
	require.Empty(t, issuer)
	require.Empty(t, resource)

	cfg.MCPOAuth.Enabled = true
	_, _, err = cfg.MCPOAuthURLs()
	require.ErrorContains(t, err, "session.cookie_secure")
	cfg.Session.CookieSecure = true

	for _, invalid := range []string{
		"http://127.0.0.1:3002",
		"https://user@mcp.example.test",
		"https://mcp.example.test/nested",
		"https://mcp.example.test/",
		"https://mcp.example.test/%2f",
		"https://mcp.example.test?",
		"https://mcp.example.test#",
		"https://mcp.example.test:",
		"https://mcp.example.test:99999",
	} {
		cfg.FrontendURL = invalid
		_, _, err = cfg.MCPOAuthURLs()
		require.Error(t, err, "%s", invalid)
	}
	cfg.FrontendURL = "https://MCP.example.test:9443"
	issuer, resource, err = cfg.MCPOAuthURLs()
	require.NoError(t, err)
	require.Equal(t, "https://mcp.example.test:9443/oauth/mcp", issuer)
	require.Equal(t, "https://mcp.example.test:9443/api/mcp", resource)
}

func TestMCPOAuthClientConfiguration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.toml")
	require.NoError(t, os.WriteFile(path, []byte(`
frontend_url = "https://core.example.test"
[security]
encryption_key_hex = "`+testEncryptionKeyHex+`"
[session]
cookie_secure = true
[mcp_oauth]
enabled = true
[[mcp_oauth.clients]]
id = "desktop"
name = "Desktop MCP"
redirect_uris = ["http://127.0.0.1/callback"]
`), 0o600))

	cfg, err := LoadWithArgs(path, nil)
	require.NoError(t, err)
	require.True(t, cfg.MCPOAuth.Enabled)
	require.Equal(t, []MCPOAuthClientConfig{{
		ID: "desktop", Name: "Desktop MCP", RedirectURIs: []string{"http://127.0.0.1/callback"},
	}}, cfg.MCPOAuth.Clients)

	cfg, err = LoadWithArgs(path, []string{"--mcp-oauth-enabled=false"})
	require.NoError(t, err)
	require.False(t, cfg.MCPOAuth.Enabled)
}
