package backend

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gofiber/fiber/v3"
	"github.com/gofiber/fiber/v3/middleware/session"
	"github.com/stretchr/testify/require"

	backendconfig "github.com/Braidplane/braidplane-core/config/backend"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/postgres/organizations"
	"github.com/Braidplane/braidplane-core/service/admissionsvc"
	"github.com/Braidplane/braidplane-core/service/authorization"
	workerproducer "github.com/Braidplane/braidplane-core/service/worker/producer"
	corehttp "github.com/Braidplane/braidplane-core/transport/http"
)

type unusedMCPAudit struct{ workerproducer.EventProducer }

func TestRegisterMCPOAuth(t *testing.T) {
	t.Parallel()

	cfg := &backendconfig.Config{FrontendURL: "https://core.example.test"}
	cfg.Session.CookieSecure = true
	txm := testutil.FakeTransactionManager{}
	policy, err := authorization.New(nil, nil)
	require.NoError(t, err)
	limiter := httpsecurity.NewMemoryAbuseLimiter()
	admin := corehttp.MCPMachineAdministrationConfig{
		Audit: unusedMCPAudit{}, Policy: policy, Admission: admissionsvc.New(txm, organizations.NewRepository()),
		Sessions:      session.NewStore(backendSessionConfig(nil, cfg.Session)),
		AbuseLimiter:  limiter,
		RequestLimit:  10,
		RequestWindow: time.Minute,
	}

	for _, enabled := range []bool{false, true} {
		cfg.MCPOAuth.Enabled = enabled
		app := fiber.New(fiber.Config{ErrorHandler: apierror.Middleware(), TrustProxy: true, TrustProxyConfig: fiber.TrustProxyConfig{Proxies: []string{"0.0.0.0"}}})
		tokens, err := registerMCPOAuth(app, cfg, txm, func(c fiber.Ctx) error { return c.Next() }, admin)
		require.NoError(t, err)
		if enabled {
			require.NotNil(t, tokens)
			require.NoError(t, (&corehttp.Server{}).RegisterMCPEndpoint(app, "core.example.test", tokens, limiter, 10, time.Minute, nil))
		} else {
			require.Nil(t, tokens)
		}

		api := fiber.New()
		api.Get("/ready", func(c fiber.Ctx) error { return c.SendStatus(fiber.StatusNoContent) })
		app.Use("/api", api)
		request := func(method, path string, want int) http.Header {
			t.Helper()
			req := httptest.NewRequestWithContext(t.Context(), method, "http://backend.test"+path, nil)
			req.Header.Set(fiber.HeaderXForwardedHost, "core.example.test")
			req.Header.Set(fiber.HeaderXForwardedProto, "https")
			req.Header.Set(fiber.HeaderContentType, fiber.MIMEApplicationJSON)
			res, err := app.Test(req)
			require.NoError(t, err)
			require.NoError(t, res.Body.Close())
			require.Equal(t, want, res.StatusCode, "%s %s enabled=%t", method, path, enabled)
			return res.Header
		}
		request(http.MethodGet, "/api/ready", http.StatusNoContent)
		if !enabled {
			request(http.MethodPost, httpsecurity.MCPResourcePath, http.StatusNotFound)
			request(http.MethodGet, httpsecurity.MCPIssuerMetadataPath, http.StatusNotFound)
			request(http.MethodGet, httpsecurity.MCPAuthorizePath, http.StatusNotFound)
			request(http.MethodGet, httpsecurity.MCPUserGrantsPath, http.StatusNotFound)
			continue
		}
		header := request(http.MethodPost, httpsecurity.MCPResourcePath, http.StatusUnauthorized)
		require.Contains(t, header.Get(fiber.HeaderWWWAuthenticate), httpsecurity.MCPResourceMetadataPath)
		request(http.MethodGet, httpsecurity.MCPResourceMetadataPath, http.StatusOK)
		request(http.MethodGet, httpsecurity.MCPIssuerMetadataPath, http.StatusOK)
		header = request(http.MethodGet, httpsecurity.MCPAuthorizePath, http.StatusSeeOther)
		require.Contains(t, header.Get(fiber.HeaderLocation), "/auth/login?return_to=")
		require.Equal(t, "no-store", header.Get(fiber.HeaderCacheControl))
		request(http.MethodPost, httpsecurity.MCPTokenPath, http.StatusBadRequest)
		header = request(http.MethodGet, httpsecurity.MCPUserGrantsPath, http.StatusSeeOther)
		require.Contains(t, header.Get(fiber.HeaderLocation), "/auth/login?return_to=")
		request(http.MethodPost, httpsecurity.MCPUserGrantsPath, http.StatusForbidden)
		request(http.MethodPost, "/oauth/mcp/organizations/test/api-keys/worker/machine-clients", http.StatusForbidden)
	}
}
