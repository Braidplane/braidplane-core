package http

import (
	"bytes"
	"log/slog"
	"net/http/httptest"
	"testing"

	"github.com/gofiber/fiber/v3"
	"github.com/stretchr/testify/require"
)

func TestInventoryAuditMatchesCaseInsensitiveRoutes(t *testing.T) {
	var audit bytes.Buffer
	app := fiber.New()
	app.Use(NewInventoryAuditMiddleware(slog.New(slog.NewJSONHandler(&audit, nil)), nil))
	app.Get("/api/admin/inventory/users", func(c fiber.Ctx) error {
		return c.SendStatus(fiber.StatusOK)
	})

	request := httptest.NewRequestWithContext(t.Context(), fiber.MethodGet, "/API/ADMIN/INVENTORY/USERS", nil)
	response, err := app.Test(request)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	require.Equal(t, fiber.StatusOK, response.StatusCode)
	require.Equal(t, "no-store", response.Header.Get(fiber.HeaderCacheControl))
	require.Contains(t, audit.String(), `"action":"listInventoryUsers"`)
}

func TestInventoryRequiresConfiguredService(t *testing.T) {
	app, _ := newTestApp(t, testServerConfig{
		authService: allowAuthorizationService(),
		middleware:  []fiber.Handler{patPrincipalMiddleware(false)},
	})
	response, err := app.Test(httptest.NewRequestWithContext(t.Context(), fiber.MethodGet, "/admin/inventory/users", nil))
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	require.Equal(t, fiber.StatusInternalServerError, response.StatusCode)
}
