package httpsecurity

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gofiber/fiber/v3"
	"github.com/stretchr/testify/require"
)

func TestMCPOAuthIngress(t *testing.T) {
	t.Parallel()
	const authority = "core.example.test"
	for _, tc := range []struct {
		name, forwardedHost, forwardedScheme, origin, fetchSite, method, route string
		trusted                                                                bool
		want                                                                   int
	}{
		{name: "trusted HTTPS", trusted: true, forwardedHost: authority, forwardedScheme: "https", want: http.StatusNoContent},
		{name: "same origin", trusted: true, forwardedHost: authority, forwardedScheme: "https", origin: "https://" + authority, want: http.StatusNoContent},
		{name: "opaque same-origin consent form", trusted: true, forwardedHost: authority, forwardedScheme: "https", origin: "null", fetchSite: "same-origin", method: http.MethodPost, want: http.StatusNoContent},
		{name: "opaque cross-origin consent form", trusted: true, forwardedHost: authority, forwardedScheme: "https", origin: "null", fetchSite: "cross-site", method: http.MethodPost, want: http.StatusForbidden},
		{name: "opaque token request", trusted: true, forwardedHost: authority, forwardedScheme: "https", origin: "null", fetchSite: "same-origin", method: http.MethodPost, route: MCPTokenPath, want: http.StatusForbidden},
		{name: "untrusted forwarded headers", forwardedHost: authority, forwardedScheme: "https", want: http.StatusNotFound},
		{name: "another host", trusted: true, forwardedHost: "other.example.test", forwardedScheme: "https", want: http.StatusNotFound},
		{name: "another origin", trusted: true, forwardedHost: authority, forwardedScheme: "https", origin: "https://other.example.test", want: http.StatusForbidden},
		{name: "unsecured proxy", trusted: true, forwardedHost: authority, forwardedScheme: "http", want: http.StatusNotFound},
		{name: "forwarded list", trusted: true, forwardedHost: authority + ", other.example.test", forwardedScheme: "https", want: http.StatusNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app := fiber.New(fiber.Config{TrustProxy: tc.trusted, TrustProxyConfig: fiber.TrustProxyConfig{Proxies: []string{"0.0.0.0"}}})
			method, route := tc.method, tc.route
			if method == "" {
				method = http.MethodGet
			}
			if route == "" {
				route = MCPAuthorizePath
			}
			app.Add([]string{method}, route, MCPOAuthIngress(authority), func(c fiber.Ctx) error { return c.SendStatus(fiber.StatusNoContent) })
			req := httptest.NewRequestWithContext(t.Context(), method, "http://internal.test"+route, nil)
			req.Header.Set(fiber.HeaderXForwardedHost, tc.forwardedHost)
			req.Header.Set(fiber.HeaderXForwardedProto, tc.forwardedScheme)
			if tc.fetchSite != "" {
				req.Header.Set("Sec-Fetch-Site", tc.fetchSite)
			}
			if tc.origin != "" {
				req.Header.Set(fiber.HeaderOrigin, tc.origin)
			}
			res, err := app.Test(req)
			require.NoError(t, err)
			require.NoError(t, res.Body.Close())
			require.Equal(t, tc.want, res.StatusCode)
		})
	}
}
