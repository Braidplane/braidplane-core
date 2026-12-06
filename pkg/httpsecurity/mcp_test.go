package httpsecurity

import (
	"bufio"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gofiber/fiber/v3"
	"github.com/stretchr/testify/require"
)

func TestMCPRequestBodyLimitBeforeRouting(t *testing.T) {
	app := fiber.New()
	LimitMCPRequestBody(app)
	app.Post(MCPResourcePath, func(c fiber.Ctx) error { return c.SendStatus(http.StatusNoContent) })
	app.Post("/other", func(c fiber.Ctx) error { return c.SendStatus(http.StatusNoContent) })
	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- app.Listener(listener, fiber.ListenConfig{DisableStartupMessage: true}) }()
	t.Cleanup(func() {
		require.NoError(t, app.ShutdownWithTimeout(time.Second))
		require.NoError(t, <-done)
	})
	client := &http.Client{Timeout: 5 * time.Second}

	for _, tc := range []struct {
		path          string
		bytes, status int
		chunked       bool
	}{
		{path: MCPResourcePath, bytes: MCPMaxEnvelopeBytes, status: http.StatusNoContent},
		{path: MCPResourcePath, bytes: MCPMaxEnvelopeBytes + 1, status: http.StatusRequestEntityTooLarge},
		{path: MCPResourcePath, bytes: MCPMaxEnvelopeBytes + 1, status: http.StatusRequestEntityTooLarge, chunked: true},
		{path: "/other", bytes: MCPMaxEnvelopeBytes + 1, status: http.StatusNoContent},
	} {
		if tc.status == http.StatusRequestEntityTooLarge {
			// Supply the known size without racing to write the rejected body.
			conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", listener.Addr().String())
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })
			require.NoError(t, conn.SetDeadline(time.Now().Add(5*time.Second)))
			if tc.chunked {
				_, err = fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: local\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n%x\r\n", tc.path, tc.bytes)
			} else {
				_, err = fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: local\r\nContent-Length: %d\r\nConnection: close\r\n\r\n", tc.path, tc.bytes)
			}
			require.NoError(t, err)
			response, err := http.ReadResponse(bufio.NewReader(conn), nil)
			require.NoError(t, err)
			require.Equal(t, tc.status, response.StatusCode)
			require.NoError(t, response.Body.Close())
			require.NoError(t, conn.Close())
			continue
		}
		request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://"+listener.Addr().String()+tc.path,
			strings.NewReader(strings.Repeat("x", tc.bytes)))
		require.NoError(t, err)
		response, err := client.Do(request)
		require.NoError(t, err)
		require.NoError(t, response.Body.Close())
		require.Equal(t, tc.status, response.StatusCode, "%s length=%d chunked=%t", tc.path, tc.bytes, tc.chunked)
	}
}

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
