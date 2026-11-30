package main

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/client"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

type inventoryCommand struct {
	ServerURL     string                `name:"server-url" env:"BRAIDPLANE_SERVER_URL" help:"Base URL of the Braidplane API, including /api."`
	Users         inventoryUsersCommand `cmd:"" help:"List instance users."`
	Organizations inventoryPageFlags    `cmd:"" help:"List instance organizations."`
}

type inventoryPageFlags struct {
	Limit  *int32  `help:"Maximum number of items (1-100, default 20)."`
	Cursor *string `help:"Next cursor from the previous page."`
}

type inventoryUsersCommand struct {
	inventoryPageFlags
	Slug  *string `help:"Match a single user slug."`
	Email *string `help:"Match a full stored email address."`
}

func runInventoryCLI(ctx context.Context, command string, flags inventoryCommand, stdout io.Writer) error {
	baseURL, err := url.Parse(strings.TrimSpace(flags.ServerURL))
	if err != nil || baseURL.Hostname() == "" || baseURL.User != nil || baseURL.RawQuery != "" ||
		baseURL.ForceQuery || strings.Contains(flags.ServerURL, "#") {
		return xerror.ValidationFailed().Detail("set --server-url or BRAIDPLANE_SERVER_URL to the API base URL without credentials, query or fragment")
	}
	host := baseURL.Hostname()
	loopbackHTTP := baseURL.Scheme == "http" && (strings.EqualFold(host, "localhost") || net.ParseIP(host).IsLoopback())
	if baseURL.Scheme != "https" && !loopbackHTTP {
		return xerror.ValidationFailed().Detail("the API base URL requires HTTPS outside loopback")
	}
	token := strings.TrimSpace(os.Getenv("BRAIDPLANE_PAT"))
	if token == "" {
		return xerror.ValidationFailed().Detail("set BRAIDPLANE_PAT to a user personal access token")
	}
	client, err := api.NewClientWithResponses(baseURL.String(),
		api.WithHTTPClient(&http.Client{
			Timeout:       30 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}),
		api.WithRequestEditorFn(func(_ context.Context, request *http.Request) error {
			request.Header.Set("Authorization", "Bearer "+token)
			return nil
		}),
	)
	if err != nil {
		return xerror.Unexpected().Detail("create inventory API client")
	}

	if command == "inventory users" {
		opts := flags.Users
		resp, err := client.ListInventoryUsersWithResponse(ctx, &api.ListInventoryUsersParams{
			Limit: opts.Limit, Cursor: opts.Cursor, Slug: opts.Slug, Email: opts.Email,
		})
		if err != nil {
			return xerror.Unexpected().Detail("inventory request failed")
		}
		return writeInventoryPage(stdout, resp.StatusCode(), resp.JSON200)
	}
	opts := flags.Organizations
	resp, err := client.ListInventoryOrganizationsWithResponse(ctx, &api.ListInventoryOrganizationsParams{
		Limit: opts.Limit, Cursor: opts.Cursor,
	})
	if err != nil {
		return xerror.Unexpected().Detail("inventory request failed")
	}
	return writeInventoryPage(stdout, resp.StatusCode(), resp.JSON200)
}

func writeInventoryPage[T any](stdout io.Writer, status int, page *T) error {
	if status != http.StatusOK {
		return xerror.Unexpected().Detailf("inventory request returned HTTP %d", status)
	}
	if page == nil {
		return xerror.Unexpected().Detail("inventory API returned an invalid page")
	}
	if err := json.NewEncoder(stdout).Encode(page); err != nil {
		return xerror.Wrapf("write inventory JSON: %w", err)
	}
	return nil
}
