package e2e

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gofiber/fiber/v3"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	transport "github.com/Braidplane/braidplane-core/transport/http"
)

func checkMCPResource(t *testing.T, server *transport.Server, tokens *mcpauthsvc.TokenService,
	user, machine, account, nativeKey, refresh string, rest func(*testing.T, string, string, string, string, int) string,
) {
	t.Helper()
	call := newMCPFixtureCall(t, server, tokens)
	scope := func(project string) string { return fmt.Sprintf(`{"path":{"project_slug":%q}}`, project) }
	read := func(token, project string) string { return call(token, "get_project", scope(project), http.StatusOK) }
	for _, token := range []string{user, machine} {
		require.JSONEq(t, rest(t, http.MethodGet, "/organizations/first/projects/visible", token, "", http.StatusOK), mcpStructuredResult(t, read(token, "visible")))
		require.Contains(t, read(token, "hidden"), "AUTH_FORBIDDEN")
		require.Contains(t, read(token, "policy-unavailable"), "INTERNAL_SERVER_ERROR")
		require.Contains(t, call(token, "get_project", `{"path":{"slug":"second","project_slug":"visible"}}`, http.StatusOK), "VALIDATION_FAILED")
		require.Contains(t, call(token, "update_organization", `{"body":{"name":"No write grant"}}`, http.StatusOK), "AUTH_FORBIDDEN")
		require.Contains(t, call(token, "create_personal_access_token", `{}`, http.StatusBadRequest), "-32602")
	}
	for _, token := range []string{account, refresh, nativeKey} {
		call(token, "get_project", scope("visible"), http.StatusUnauthorized)
	}
	disabled := fiber.New()
	disabled.All(httpsecurity.MCPResourcePath, func(c fiber.Ctx) error { return c.SendStatus(fiber.StatusNotFound) })
	for _, token := range []string{user, machine} {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "http://backend.test/api/mcp", strings.NewReader("{}"))
		req.Header.Set("Authorization", "Bearer "+token)
		res, err := disabled.Test(req)
		require.NoError(t, err)
		require.NoError(t, res.Body.Close())
		require.Equal(t, http.StatusNotFound, res.StatusCode)
		require.Empty(t, res.Header.Get("WWW-Authenticate"))
		require.Contains(t, read(token, "visible"), "Visible first")
	}
}

func requireMCPErrorCode(t *testing.T, raw, code string) {
	t.Helper()
	var reply struct {
		Result struct {
			IsError bool `json:"isError"`
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"result"`
	}
	require.NoError(t, json.Unmarshal([]byte(raw), &reply))
	require.True(t, reply.Result.IsError, "%s", raw)
	require.Len(t, reply.Result.Content, 1)
	require.Contains(t, reply.Result.Content[0].Text, code)
}

func mcpStructuredResult(t *testing.T, raw string) string {
	t.Helper()
	var reply struct {
		Result struct {
			Structured json.RawMessage `json:"structuredContent"`
			IsError    bool            `json:"isError"`
		} `json:"result"`
	}
	require.NoError(t, json.Unmarshal([]byte(raw), &reply))
	require.False(t, reply.Result.IsError, "%s", raw)
	require.NotEmpty(t, reply.Result.Structured, "%s", raw)
	var object map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(reply.Result.Structured, &object))
	require.NotNil(t, object)
	return string(reply.Result.Structured)
}

type mcpFixtureCall = func(token, name, args string, status int) string

func newMCPFixtureCall(t *testing.T, server *transport.Server, tokens *mcpauthsvc.TokenService) mcpFixtureCall {
	t.Helper()
	return newMCPFixtureCallForVersion(t, server, tokens, "2026-07-28")
}

func newMCPFixtureCallForVersion(t *testing.T, server *transport.Server, tokens *mcpauthsvc.TokenService, version string) func(string, string, string, int) string {
	t.Helper()
	return newMCPFixtureCallWithTimeout(t, server, tokens, version, 5*time.Second)
}

func newMCPFixtureCallWithTimeout(t *testing.T, server *transport.Server, tokens *mcpauthsvc.TokenService, version string, timeout time.Duration) func(string, string, string, int) string {
	t.Helper()
	app := fiber.New(fiber.Config{ErrorHandler: apierror.Middleware(), TrustProxy: true, TrustProxyConfig: fiber.TrustProxyConfig{Proxies: []string{"0.0.0.0"}}})
	limiter := httpsecurity.NewMemoryAbuseLimiter()
	app.Use(httpsecurity.MCPResourcePath, transport.NewMCPOrganizationAbuseMiddleware(nil, limiter, 100, 100, time.Minute))
	require.NoError(t, server.RegisterMCPEndpoint(app, "api.example.test", tokens, limiter, 100, time.Minute, nil))
	return func(token, name, args string, status int) string {
		t.Helper()
		meta := ""
		if version == "2026-07-28" {
			meta = `,"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{},"io.modelcontextprotocol/clientInfo":{"name":"fixture","version":"1"}}`
		}
		body := fmt.Sprintf(`{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":%q,"arguments":%s%s}}`, name, args, meta)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "http://backend.test/api/mcp", strings.NewReader(body))
		req.Header.Set("Accept", "application/json, text/event-stream")
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Forwarded-Host", "api.example.test")
		req.Header.Set("X-Forwarded-Proto", "https")
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Mcp-Protocol-Version", version)
		if version == "2026-07-28" {
			req.Header.Set("Mcp-Method", "tools/call")
			req.Header.Set("Mcp-Name", name)
		}
		res, err := app.Test(req, fiber.TestConfig{Timeout: timeout, FailOnTimeout: true})
		require.NoError(t, err)
		defer func() { require.NoError(t, res.Body.Close()) }()
		raw, err := io.ReadAll(res.Body)
		require.NoError(t, err)
		require.Equal(t, status, res.StatusCode, "%s", raw)
		require.Equal(t, "private, no-store", res.Header.Get("Cache-Control"))
		return string(raw)
	}
}
