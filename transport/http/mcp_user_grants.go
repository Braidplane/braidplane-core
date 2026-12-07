package http

import (
	"net/url"

	"github.com/gofiber/fiber/v3"
	"github.com/gofiber/fiber/v3/extractors"
	"github.com/gofiber/fiber/v3/middleware/session"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
)

// RegisterMCPUserGrantRoutes exposes a user's own grants for the active browser scope.
func RegisterMCPUserGrantRoutes(app *fiber.App, tokens *mcpauthsvc.TokenService, store *session.Store) error {
	if app == nil || tokens == nil || tokens.Deployment() == nil || store == nil || store.Extractor.Source != extractors.SourceCookie {
		return xerror.Unexpected().Detail("MCP user grant management requires a token service and browser session store")
	}
	_, metadata := tokens.Deployment().IssuerDiscovery()
	issuer, err := url.Parse(metadata.Issuer)
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	paths, err := mcpOAuthRoutePaths(app, []string{issuer.JoinPath("grants").String()})
	if err != nil {
		return err
	}
	path := paths[0]
	app.Get(path, func(c fiber.Ctx) error {
		setMCPBrowserHeaders(c)
		query, ok := mcpOAuthValues(c.Request().URI().QueryString())
		if !ok {
			return mcpOAuthError(c, fiber.StatusBadRequest, mcpOAuthInvalidRequest)
		}
		destination := path
		browser := mcpBrowserIdentity(c, store)
		scope, validScope := applyMCPBrowserScope(query, &browser)
		if !validScope {
			return mcpOAuthError(c, fiber.StatusBadRequest, mcpOAuthInvalidRequest)
		}
		if scope != "" {
			query.Del(scope)
			destination += "?" + url.Values{scope: {"1"}}.Encode()
		}
		if len(query) != 0 && (len(query) != 1 || !query.Has("after")) {
			return mcpOAuthError(c, fiber.StatusBadRequest, mcpOAuthInvalidRequest)
		}
		if browser.User == "" {
			if len(c.Request().Header.PeekAll(fiber.HeaderAuthorization)) != 0 {
				return mcpOAuthError(c, fiber.StatusForbidden, mcpOAuthInvalidRequest)
			}
			return mcpConsentRedirect(c, "/auth/login?return_to="+url.QueryEscape(destination))
		}
		ids, next, err := tokens.ListUserClients(c.Context(), browser, query.Get("after"))
		if err != nil {
			return mapServiceError(err)
		}
		csrf, err := httpsecurity.EnsureCSRFToken(c, store)
		if err != nil {
			return mapServiceError(err)
		}
		canSelectInventory, err := tokens.CanSelectInstanceInventory(c.Context(), browser)
		if err != nil {
			return mapServiceError(err)
		}
		return c.JSON(model.MCPUserGrantsView{
			Organization: browser.Organization, ClientIDs: ids, NextCursor: next, CSRF: csrf,
			InstanceInventory: browser.InstanceInventory, CanSelectInstanceInventory: canSelectInventory,
		}, model.MCPUserGrantsViewMediaType)
	})
	app.Post(path, func(c fiber.Ctx) error {
		setMCPBrowserHeaders(c)
		browser := mcpBrowserIdentity(c, store)
		if browser.User == "" {
			return mcpOAuthError(c, fiber.StatusForbidden, mcpOAuthInvalidRequest)
		}
		form, ok := mcpOAuthForm(c)
		destination := path
		scope, validScope := applyMCPBrowserScope(form, &browser)
		if !validScope {
			return mcpOAuthError(c, fiber.StatusBadRequest, mcpOAuthInvalidRequest)
		}
		if scope != "" {
			form.Del(scope)
			destination += "?" + url.Values{scope: {"1"}}.Encode()
		}
		if !ok || len(form) != 3 || !form.Has("organization") || !form.Has(httpsecurity.CSRFFormField) ||
			form.Get("client_id") == "" || c.Get(httpsecurity.CSRFHeader) != "" {
			return mcpOAuthError(c, fiber.StatusBadRequest, mcpOAuthInvalidRequest)
		}
		if form.Get("organization") != browser.Organization.String() {
			return mcpOAuthError(c, fiber.StatusForbidden, mcpOAuthInvalidRequest)
		}
		valid, err := httpsecurity.ValidateCSRFToken(c, store)
		if err != nil {
			return mapServiceError(err)
		}
		if !valid {
			return mcpOAuthError(c, fiber.StatusForbidden, mcpOAuthInvalidRequest)
		}
		if err := tokens.DisconnectUserClient(c.Context(), browser, form.Get("client_id")); err != nil {
			return mapServiceError(err)
		}
		return mcpConsentRedirect(c, destination)
	})
	return nil
}
