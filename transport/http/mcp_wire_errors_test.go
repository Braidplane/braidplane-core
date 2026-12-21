package http

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gofiber/fiber/v3"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

func TestMCPToolBoundaryWireErrorRedaction(t *testing.T) {
	rpc := func(code int) string {
		return fmt.Sprintf(`{"error":{"code":%d,"message":"private diagnostic"}}`, code)
	}
	for _, tc := range []struct {
		name, body, version          string
		status, wantStatus, wantCode int
	}{
		{"oversized", strings.Repeat("x", 257), "", 200, 500, -32603},
		{"invalid request", "private diagnostic", "", 400, 400, -32600},
		{"upstream failure", "private diagnostic", "", 502, 500, -32603},
		{"header", rpc(mcp.CodeHeaderMismatch), "", 400, 400, mcp.CodeHeaderMismatch},
		{"method", rpc(-32601), "", 404, 404, -32601},
		{"unknown", rpc(-32001), "", 500, 500, -32001},
		{"invalid date", rpc(mcp.CodeUnsupportedProtocolVersion), "2026-99-99", 400, 400, mcp.CodeUnsupportedProtocolVersion},
		{"invalid version", rpc(mcp.CodeUnsupportedProtocolVersion), "private", 400, 400, mcp.CodeUnsupportedProtocolVersion},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app := fiber.New()
			app.Get("/", func(c fiber.Ctx) error {
				c.Status(tc.status).Response().SetBodyString(tc.body)
				return sanitizeMCPWireResponse(c, json.RawMessage("42"), 256)
			})
			req := httptest.NewRequestWithContext(t.Context(), "GET", "/", nil)
			req.Header.Set(mcpVersionHeader, tc.version)
			resp, err := app.Test(req)
			require.NoError(t, err)
			defer func() { require.NoError(t, resp.Body.Close()) }()
			require.Equal(t, tc.wantStatus, resp.StatusCode)
			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.NotContains(t, string(body), "private")
			require.NotContains(t, string(body), "2026-99-99")
			var reply struct {
				ID    int
				Error mcpWireError
			}
			require.NoError(t, json.Unmarshal(body, &reply))
			require.Equal(t, 42, reply.ID)
			require.Equal(t, tc.wantCode, reply.Error.Code)
			require.NotEmpty(t, reply.Error.Message)
		})
	}
}

func TestMCPToolBoundaryEndpointRejections(t *testing.T) {
	cfg := mcpEndpointConfig{
		limiter: httpsecurity.NewMemoryAbuseLimiter(), requestLimit: 100, requestWindow: time.Minute,
		authenticate: func(ctx context.Context, token, _ string) (context.Context, authorization.DelegatedPrincipal, error) {
			switch token {
			case "outage":
				return ctx, authorization.DelegatedPrincipal{}, xerror.Unexpected().Detail("private diagnostic")
			case "incomplete":
				return ctx, authorization.DelegatedPrincipal{User: "member", Organization: "acme"}, nil
			default:
				return ctx, authorization.DelegatedPrincipal{User: "member", Organization: "acme", PrincipalID: "member:1"}, nil
			}
		},
	}
	app := fiber.New()
	app.Use(newMCPEndpoint(cfg, &mcpCatalog{}))
	const call = `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"list_projects"}}`
	for _, tc := range []struct {
		name, suffix, auth, media, body string
		status                          int
	}{
		{"wrong path", "/extra", "Bearer test", "application/json", call, 404},
		{"query", "?a=b", "Bearer test", "application/json", call, 400},
		{"wrong media", "", "Bearer test", "text/plain", call, 415},
		{"oversized envelope", "", "Bearer test", "application/json", strings.Repeat("x", httpsecurity.MCPMaxEnvelopeBytes+1), 413},
		{"wrong scheme", "", "Basic test", "application/json", call, 401},
		{"identity missing", "", "Bearer incomplete", "application/json", call, 401},
		{"auth unavailable", "", "Bearer outage", "application/json", call, 503},
		{"oversized tool", "", "Bearer test", "application/json", call + strings.Repeat(" ", mcpBudgetForTool("list_projects").request), 413},
		{"unknown notification", "", "Bearer test", "application/json", `{"jsonrpc":"2.0","method":"notifications/unknown"}`, 202},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), "POST", httpsecurity.MCPResourcePath+tc.suffix, strings.NewReader(tc.body))
			req.Header.Set("Content-Type", tc.media)
			req.Header.Set("Authorization", tc.auth)
			req.Header.Set(mcpVersionHeader, mcpLegacy)
			resp, err := app.Test(req)
			require.NoError(t, err)
			defer func() { require.NoError(t, resp.Body.Close()) }()
			require.Equal(t, tc.status, resp.StatusCode)
			require.Equal(t, "private, no-store", resp.Header.Get("Cache-Control"))
			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.NotContains(t, string(body), "private diagnostic")
		})
	}
}
