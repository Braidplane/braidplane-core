package httpsecurity

import (
	"net/url"
	"strconv"
	"strings"

	"github.com/gofiber/fiber/v3"
	"github.com/valyala/fasthttp"
)

const (
	MCPMaxRequestBytes = 64 * 1024
	// MCPMaxEnvelopeBytes includes the larger, reviewed document arguments.
	MCPMaxEnvelopeBytes       = 2 * 1024 * 1024
	MCPIssuerPath             = "/oauth/mcp"
	MCPResourcePath           = "/api/mcp"
	MCPAuthorizePath          = MCPIssuerPath + "/authorize"
	MCPAccountOnlyQuery       = "account_only"
	MCPInstanceInventoryQuery = "instance_inventory"
	MCPTokenPath              = MCPIssuerPath + "/token"
	MCPRevokePath             = MCPIssuerPath + "/revoke"
	MCPUserGrantsPath         = MCPIssuerPath + "/grants"
	MCPIssuerMetadataPath     = "/.well-known/oauth-authorization-server" + MCPIssuerPath
	MCPResourceMetadataPath   = "/.well-known/oauth-protected-resource" + MCPResourcePath
	MCPMachineClientsPath     = MCPIssuerPath + "/organizations/:slug/api-keys/:api_key_slug/machine-clients"
)

// LimitMCPRequestBody applies the endpoint limit before Fiber reads the body.
func LimitMCPRequestBody(app *fiber.App) {
	server := app.Server()
	previous := server.HeaderReceived
	server.HeaderReceived = func(header *fasthttp.RequestHeader) fasthttp.RequestConfig {
		var cfg fasthttp.RequestConfig
		if previous != nil {
			cfg = previous(header)
		}
		if string(header.Method()) != fiber.MethodPost {
			return cfg
		}
		uri := fasthttp.AcquireURI()
		defer fasthttp.ReleaseURI(uri)
		if err := uri.Parse(header.Host(), header.RequestURI()); err != nil {
			return cfg
		}
		if string(uri.PathOriginal()) == MCPResourcePath {
			if cfg.MaxRequestBodySize <= 0 {
				cfg.MaxRequestBodySize = server.MaxRequestBodySize
			}
			if cfg.MaxRequestBodySize <= 0 || cfg.MaxRequestBodySize > MCPMaxEnvelopeBytes {
				cfg.MaxRequestBodySize = MCPMaxEnvelopeBytes
			}
		}
		return cfg
	}
}

// MCPExactResourcePath rejects aliases that a case-insensitive router may match.
func MCPExactResourcePath(c fiber.Ctx) bool {
	return string(c.Request().URI().PathOriginal()) == MCPResourcePath
}

// MCPOAuthAuthority validates the HTTPS browser origin shared by the frontend and API.
func MCPOAuthAuthority(raw string) (string, bool) {
	origin, err := url.Parse(raw)
	if err != nil || origin.Scheme != "https" || origin.Hostname() == "" || origin.User != nil ||
		origin.Opaque != "" || origin.Path != "" || origin.ForceQuery || origin.RawQuery != "" ||
		strings.ContainsAny(raw, "#\\%") || strings.ContainsFunc(raw, func(r rune) bool { return r <= ' ' || r >= 127 }) {
		return "", false
	}
	if port := origin.Port(); port != "" {
		number, err := strconv.ParseUint(port, 10, 16)
		if err != nil || number == 0 || strconv.FormatUint(number, 10) != port {
			return "", false
		}
	} else if strings.HasSuffix(origin.Host, ":") {
		return "", false
	}
	return strings.TrimSuffix(strings.ToLower(origin.Host), ":443"), true
}

// MCPOAuthIngress accepts the fixed HTTPS authority from TLS or a trusted proxy.
func MCPOAuthIngress(authority string) fiber.Handler {
	origin := "https://" + authority
	return func(c fiber.Ctx) error {
		host := string(c.Request().Header.Host())
		secure := c.RequestCtx().IsTLS()
		if c.IsProxyTrusted() {
			if values := c.Request().Header.PeekAll(fiber.HeaderXForwardedHost); len(values) == 1 {
				host = string(values[0])
			}
			if values := c.Request().Header.PeekAll(fiber.HeaderXForwardedProto); len(values) == 1 {
				secure = secure || string(values[0]) == "https"
			}
		}
		if !secure || !strings.EqualFold(strings.TrimSuffix(host, ":443"), authority) {
			return c.SendStatus(fiber.StatusNotFound)
		}
		origins := c.Request().Header.PeekAll(fiber.HeaderOrigin)
		if len(origins) > 1 || (len(origins) == 1 && string(origins[0]) != origin && !isMCPBrowserFormOrigin(c, string(origins[0]))) {
			return c.SendStatus(fiber.StatusForbidden)
		}
		return c.Next()
	}
}

func isMCPBrowserFormOrigin(c fiber.Ctx, origin string) bool {
	if origin != "null" || c.Method() != fiber.MethodPost || (c.Path() != MCPAuthorizePath && c.Path() != MCPUserGrantsPath) {
		return false
	}
	// The MCP browser pages' no-referrer policy can make the form origin opaque.
	// Browser fetch metadata and the handler's session CSRF check still apply.
	values := c.Request().Header.PeekAll("Sec-Fetch-Site")
	return len(values) == 1 && string(values[0]) == "same-origin"
}
