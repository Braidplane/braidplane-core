package server

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/gofiber/fiber/v3"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
)

func TestMCPOAuthProxyRendersConsentAndPreservesProtocolResponses(t *testing.T) {
	const authority = "core.example.test"
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(fiber.HeaderXForwardedHost) != authority || r.Header.Get(fiber.HeaderXForwardedProto) != "https" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		switch r.URL.Path {
		case httpsecurity.MCPAuthorizePath:
			if r.Header.Get(fiber.HeaderAcceptEncoding) != "" {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.Header().Set(fiber.HeaderCacheControl, "no-store")
			switch {
			case r.URL.Query().Has("login"):
				w.Header().Set(fiber.HeaderLocation, "/auth/login")
				w.WriteHeader(http.StatusSeeOther)
			case r.Method == http.MethodGet:
				w.Header().Set(fiber.HeaderContentType, model.MCPConsentViewMediaType)
				prompt := model.MCPConsentPrompt{ID: "test", ClientName: "<example>", Organization: "fixture"}
				if r.URL.Query().Get(httpsecurity.MCPAccountOnlyQuery) == "1" {
					prompt.Organization = ""
					prompt.ReadOperations = []string{"View your profile, including your email address"}
				}
				_ = json.NewEncoder(w).Encode(model.MCPConsentView{Prompt: &prompt, CSRF: "synthetic"})
			default:
				w.Header().Set(fiber.HeaderContentType, model.MCPConsentViewMediaType)
				_ = json.NewEncoder(w).Encode(model.MCPConsentView{Callback: "https://client.example.test/return?code=synthetic"})
			}
		case httpsecurity.MCPUserGrantsPath:
			w.Header().Set(fiber.HeaderContentType, model.MCPUserGrantsViewMediaType)
			_ = json.NewEncoder(w).Encode(model.MCPUserGrantsView{
				Organization: "fixture", ClientIDs: []string{"<client>"}, CSRF: "synthetic",
			})
		case httpsecurity.MCPIssuerMetadataPath:
			w.Header().Set(fiber.HeaderContentType, "application/json")
			_, _ = io.WriteString(w, `{"issuer":"https://core.example.test/oauth/mcp"}`)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(upstream.Close)

	app := fiber.New(fiber.Config{TrustProxy: true, TrustProxyConfig: fiber.TrustProxyConfig{Proxies: []string{"0.0.0.0"}}})
	registerAPIProxyRoutes(app, upstream.URL, authority)
	call := func(method, path string, want int) (http.Header, string) {
		t.Helper()
		req := httptest.NewRequestWithContext(t.Context(), method, "http://frontend.test"+path, nil)
		req.Header.Set(fiber.HeaderXForwardedHost, authority)
		req.Header.Set(fiber.HeaderXForwardedProto, "https")
		req.Header.Set(fiber.HeaderAcceptEncoding, "gzip")
		res, err := app.Test(req)
		require.NoError(t, err)
		body, err := io.ReadAll(res.Body)
		require.NoError(t, err)
		require.NoError(t, res.Body.Close())
		require.Equal(t, want, res.StatusCode)
		return res.Header, string(body)
	}
	consentURL := httpsecurity.MCPAuthorizePath + "?client_id=fixture&state=preserved"
	header, body := call(http.MethodGet, consentURL, http.StatusOK)
	require.Contains(t, header.Get(fiber.HeaderContentType), "text/html")
	require.Equal(t, "no-store", header.Get(fiber.HeaderCacheControl))
	require.Contains(t, body, "Authorize MCP access")
	require.Contains(t, body, "&lt;example&gt;")
	require.Contains(t, body, `action="/oauth/mcp/authorize"`)
	require.Contains(t, body, `href="/workspace?return_to=`+url.QueryEscape(consentURL)+`"`)
	require.Contains(t, body, "Organization fixture")
	require.Contains(t, body, "Use account-only access")
	accountURL := httpsecurity.MCPAuthorizePath + "?account_only=1&client_id=fixture&state=preserved"
	require.Contains(t, body, strings.ReplaceAll(accountURL, "&", "&amp;"))
	_, body = call(http.MethodGet, accountURL, http.StatusOK)
	require.Contains(t, body, "Account only")
	require.Contains(t, body, "View your profile, including your email address")
	require.Contains(t, body, `name="account_only" value="1"`)
	require.Contains(t, body, `href="/workspace?return_to=`+url.QueryEscape(consentURL)+`"`)
	require.NotContains(t, body, `value="read_write"`)
	_, body = call(http.MethodPost, httpsecurity.MCPAuthorizePath, http.StatusOK)
	require.Contains(t, body, "Return to the client")
	require.Contains(t, body, "https://client.example.test/return?code=synthetic")
	header, _ = call(http.MethodGet, httpsecurity.MCPAuthorizePath+"?login", http.StatusSeeOther)
	require.Equal(t, "/auth/login", header.Get(fiber.HeaderLocation))
	header, body = call(http.MethodGet, httpsecurity.MCPUserGrantsPath, http.StatusOK)
	require.Contains(t, header.Get(fiber.HeaderContentType), "text/html")
	require.Contains(t, body, "Organization fixture")
	require.Contains(t, body, "&lt;client&gt;")
	require.Contains(t, body, `action="/oauth/mcp/grants"`)
	header, body = call(http.MethodGet, httpsecurity.MCPIssuerMetadataPath, http.StatusOK)
	require.Equal(t, "application/json", header.Get(fiber.HeaderContentType))
	require.JSONEq(t, `{"issuer":"https://core.example.test/oauth/mcp"}`, body)
}

func TestMCPProxyDocumentRequestEnvelope(t *testing.T) {
	const hostname = "core.example.test"
	response := `{"jsonrpc":"2.0","id":9,"result":{"structuredContent":{"document":{"description":"` +
		strings.Repeat("x", 1024*1024) + `"}}}}`
	seen := make(chan int, 1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n, err := io.Copy(io.Discard, r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		seen <- int(n)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, response)
	}))
	t.Cleanup(upstream.Close)
	app := fiber.New(fiber.Config{TrustProxy: true, TrustProxyConfig: fiber.TrustProxyConfig{Proxies: []string{"0.0.0.0"}}})
	registerAPIProxyRoutes(app, upstream.URL, hostname)
	call := func(body string, status int) int64 {
		t.Helper()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "http://frontend.test"+httpsecurity.MCPResourcePath, strings.NewReader(body))
		req.Header.Set("X-Forwarded-Host", hostname)
		req.Header.Set("X-Forwarded-Proto", "https")
		req.Header.Set("Content-Type", "application/json")
		res, err := app.Test(req)
		require.NoError(t, err)
		size, err := io.Copy(io.Discard, res.Body)
		require.NoError(t, err)
		require.NoError(t, res.Body.Close())
		require.Equal(t, status, res.StatusCode)
		return size
	}
	body := `{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"create_odcs_revision","arguments":{"body":{"document":{"description":"` +
		strings.Repeat("x", 1024*1024) + `"}}}}}`
	require.EqualValues(t, len(response), call(body, http.StatusOK))
	require.Equal(t, len(body), <-seen)
	require.Empty(t, seen)
}

func TestMCPProxyInstallationGate(t *testing.T) {
	const hostname = "core.example.test"
	for _, backendEnabled := range []bool{false, true} {
		for _, frontendEnabled := range []bool{false, true} {
			seen := make(chan string, 8)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/api/ready" {
					w.WriteHeader(http.StatusNoContent)
					return
				}
				seen <- r.URL.Path
				if !backendEnabled || r.Header.Get("Authorization") != "Bearer synthetic-fixture" ||
					r.Header.Get("X-Forwarded-Host") != hostname || r.Header.Get("X-Forwarded-Proto") != "https" {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				w.Header().Set("Cache-Control", "private, no-store")
				w.WriteHeader(http.StatusAccepted)
			}))
			t.Cleanup(upstream.Close)
			app := fiber.New(fiber.Config{TrustProxy: true, TrustProxyConfig: fiber.TrustProxyConfig{Proxies: []string{"0.0.0.0"}}})
			authority := ""
			if frontendEnabled {
				authority = hostname
			}
			registerAPIProxyRoutes(app, upstream.URL, authority)
			call := func(method, path, host, origin string, want int) {
				t.Helper()
				req := httptest.NewRequestWithContext(t.Context(), method, "http://frontend.test"+path, strings.NewReader("{}"))
				req.Header.Set("X-Forwarded-Host", host)
				req.Header.Set("X-Forwarded-Proto", "https")
				if origin != "" {
					req.Header.Set("Origin", origin)
				}
				req.Header.Set("Authorization", "Bearer synthetic-fixture")
				res, err := app.Test(req)
				require.NoError(t, err)
				require.NoError(t, res.Body.Close())
				require.Equal(t, want, res.StatusCode, "%s, frontend=%t, backend=%t", path, frontendEnabled, backendEnabled)
			}
			call("GET", "/api/ready", hostname, "", 204)
			call("POST", "/api/MCP", hostname, "", 404)
			call("POST", "/api/mcp/", hostname, "", 404)
			call("POST", "/api/%6dcp", hostname, "", 404)
			call("POST", "/api//mcp", hostname, "", 404)
			call("POST", "/api/./mcp", hostname, "", 404)
			if frontendEnabled {
				call("POST", "/api/mcp", "other.example.test", "", 404)
				call("POST", "/api/mcp", hostname, "https://other.example.test", 403)
			}
			require.Empty(t, seen)
			want := http.StatusNotFound
			if backendEnabled && frontendEnabled {
				want = http.StatusAccepted
			}
			call("POST", "/api/mcp", hostname, "https://"+hostname, want)
			if frontendEnabled {
				select {
				case path := <-seen:
					require.Equal(t, "/api/mcp", path)
				default:
					t.Fatal("enabled frontend did not forward the MCP request")
				}
			} else {
				require.Empty(t, seen)
			}
		}
	}
}
