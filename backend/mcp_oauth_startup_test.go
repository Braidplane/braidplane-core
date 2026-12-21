package backend

import (
	"testing"
	"time"

	"github.com/gofiber/fiber/v3"
	"github.com/gofiber/fiber/v3/middleware/session"
	"github.com/stretchr/testify/require"

	backendconfig "github.com/Braidplane/braidplane-core/config/backend"
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/postgres"
	corehttp "github.com/Braidplane/braidplane-core/transport/http"
)

func TestBackendStartupMCPOAuthRejectsIncompleteDependencies(t *testing.T) {
	t.Parallel()
	cfg := &backendconfig.Config{FrontendURL: "https://core.example.test"}
	cfg.Session.CookieSecure = true
	cfg.MCPOAuth.Enabled = true
	var admin corehttp.MCPMachineAdministrationConfig
	check := func(tx postgres.TransactionManager, want string) {
		t.Helper()
		tokens, err := registerMCPOAuth(fiber.New(), cfg, tx, func(c fiber.Ctx) error { return c.Next() }, admin)
		require.Nil(t, tokens)
		require.ErrorContains(t, err, want)
	}
	cfg.MCPOAuth.Clients = []backendconfig.MCPOAuthClientConfig{{Name: "missing ID"}}
	check(nil, "invalid or duplicate pre-registered client")
	cfg.MCPOAuth.Clients = nil
	check(nil, "transaction manager")
	tx := testutil.FakeTransactionManager{}
	check(tx, "browser session store")
	admin.Sessions = session.NewStore(backendSessionConfig(nil, cfg.Session))
	check(tx, "MCP OAuth routes require")
	admin.AbuseLimiter = httpsecurity.NewMemoryAbuseLimiter()
	admin.RequestLimit = 10
	admin.RequestWindow = time.Minute
	check(tx, "MCP machine administration requires")
}
