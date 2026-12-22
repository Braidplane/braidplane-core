package server

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gofiber/fiber/v3"
	"github.com/gofiber/fiber/v3/middleware/proxy"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
)

func TestConsentResponseRequiresCompleteBrowserData(t *testing.T) {
	t.Parallel()
	const prompt = `{"prompt":{"ID":"fixture","can_select_instance_inventory":true},"csrf":"synthetic"}`
	for _, tc := range []struct {
		name, method, path, data string
	}{
		{"invalid consent JSON", http.MethodGet, httpsecurity.MCPAuthorizePath, `{"prompt":`},
		{"missing consent token", http.MethodGet, httpsecurity.MCPAuthorizePath, `{"prompt":{"ID":"fixture"}}`},
		{"invalid resume query", http.MethodGet, httpsecurity.MCPAuthorizePath + "?state=bad;value", prompt},
		{"relative return address", http.MethodPost, httpsecurity.MCPAuthorizePath, `{"callback":"/return"}`},
		{"missing grants token", http.MethodGet, httpsecurity.MCPUserGrantsPath, `{"organization":"fixture"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			app := fiber.New(fiber.Config{ErrorHandler: apierror.Middleware()})
			app.Use(func(c fiber.Ctx) error {
				c.Response().SetBodyString(tc.data)
				if c.Path() == httpsecurity.MCPUserGrantsPath {
					return renderMCPUserGrantsView(c)
				}
				return renderMCPConsentView(c)
			})
			res := doFrontendProbeRequest(t, app, tc.method, tc.path)
			body, err := io.ReadAll(res.Body)
			require.NoError(t, res.Body.Close())
			require.NoError(t, err)
			require.Equal(t, http.StatusInternalServerError, res.StatusCode)
			require.NotContains(t, string(body), tc.data)
		})
	}
	app := fiber.New()
	app.Get(httpsecurity.MCPAuthorizePath, func(c fiber.Ctx) error {
		c.Response().SetBodyString(prompt)
		return renderMCPConsentView(c)
	})
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, httpsecurity.MCPAuthorizePath+"?account_only=1&state=keep", nil)
	res, err := app.Test(req)
	require.NoError(t, err)
	body, err := io.ReadAll(res.Body)
	require.NoError(t, res.Body.Close())
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, res.StatusCode)
	require.Contains(t, string(body), `href="/oauth/mcp/authorize?instance_inventory=1&amp;state=keep"`)
}

// Route registration changes Fiber's process-wide proxy policy.
func TestConsentResponseUnavailableForInvalidUpstream(t *testing.T) {
	previousPolicy := proxy.WithSecurityPolicy(proxy.DefaultSecurityPolicy())
	t.Cleanup(func() { proxy.WithSecurityPolicy(previousPolicy) })
	const authority = "frontend.test"
	app := fiber.New(fiber.Config{
		ErrorHandler:     apierror.Middleware(),
		TrustProxy:       true,
		TrustProxyConfig: fiber.TrustProxyConfig{Proxies: []string{"0.0.0.0"}},
	})
	registerAPIProxyRoutes(app, "http://[invalid", authority)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, httpsecurity.MCPAuthorizePath, nil)
	req.Header.Set(fiber.HeaderXForwardedHost, authority)
	req.Header.Set(fiber.HeaderXForwardedProto, "https")
	res, err := app.Test(req)
	require.NoError(t, err)
	body, err := io.ReadAll(res.Body)
	require.NoError(t, res.Body.Close())
	require.NoError(t, err)
	require.Equal(t, http.StatusInternalServerError, res.StatusCode)
	require.NotContains(t, string(body), "[invalid")
}
