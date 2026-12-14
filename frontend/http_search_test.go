package frontend

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
	"github.com/gofiber/fiber/v3"
	"github.com/stretchr/testify/require"
)

func TestBuildQueryStatementFromRequest_HTTPSearch(t *testing.T) {
	t.Parallel()
	app := fiber.New()
	var statement api.QueryStatement
	var diagnostic string
	app.Post("/", func(c fiber.Ctx) error {
		statement, diagnostic = buildQueryStatementFromRequest(c, api.DataSourceTypeHttp)
		return c.SendStatus(http.StatusOK)
	})
	values := url.Values{"http_method": {"POST"}, "http_path": {"/search"}, "http_body": {`{"filter":"active"}`}, "http_pagination": {`{"search_cursor_field":"after","records_path":"items","next_cursor_path":"next","max_pages":3,"timeout_seconds":2}`}}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/", strings.NewReader(values.Encode()))
	req.Header.Set("Content-Type", fiber.MIMEApplicationForm)
	resp, err := app.Test(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Empty(t, diagnostic)
	got, err := statement.AsHTTPStatement()
	require.NoError(t, err)
	require.Equal(t, api.HTTPStatementMethodPOST, got.Method)
	require.NotNil(t, got.Pagination)
	require.NotNil(t, got.Pagination.SearchCursorField)
	require.Equal(t, "after", *got.Pagination.SearchCursorField)
	require.Nil(t, got.Pagination.CursorParam)
}
