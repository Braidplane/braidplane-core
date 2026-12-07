package server

import (
	"encoding/json"
	"net/url"

	"github.com/gofiber/fiber/v3"
	"github.com/gofiber/fiber/v3/middleware/proxy"

	"github.com/Braidplane/braidplane-core/frontend"
	"github.com/Braidplane/braidplane-core/frontend/views"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
)

func registerAPIProxyRoutes(app *fiber.App, backendURL, mcpAuthority string) {
	if mcpAuthority != "" {
		registerMCPOAuthProxyRoutes(app, backendURL, mcpAuthority)
	} else {
		app.All(httpsecurity.MCPResourcePath, func(c fiber.Ctx) error { return c.SendStatus(fiber.StatusNotFound) })
	}
	registerBackendProxyRoutes(app, backendURL)
}

func registerMCPOAuthProxyRoutes(app *fiber.App, backendURL, authority string) {
	defer frontend.CheckCommunityRoutes(app)()
	httpsecurity.LimitMCPRequestBody(app)
	guard := httpsecurity.MCPOAuthIngress(authority)
	forward := func(c fiber.Ctx) error {
		injectAPIProxyHeaders(c.Context(), c)
		// Forward only the authority accepted by the ingress guard.
		c.Request().Header.Set(fiber.HeaderXForwardedHost, authority)
		c.Request().Header.Set(fiber.HeaderXForwardedProto, "https")
		if err := proxy.Do(c, apiProxyTarget(backendURL, c.OriginalURL())); err != nil {
			return apierror.InternalServerError()
		}
		return nil
	}
	browser := func(mediaType string, render fiber.Handler) fiber.Handler {
		return func(c fiber.Ctx) error {
			// Browser data must stay uncompressed until the frontend renders it.
			c.Request().Header.Del(fiber.HeaderAcceptEncoding)
			if err := forward(c); err != nil {
				return err
			}
			if c.Response().StatusCode() != fiber.StatusOK || c.GetRespHeader(fiber.HeaderContentType) != mediaType {
				return nil
			}
			return render(c)
		}
	}

	app.Get(httpsecurity.MCPResourceMetadataPath, guard, forward)
	app.Get(httpsecurity.MCPIssuerMetadataPath, guard, forward)
	app.Add([]string{fiber.MethodGet, fiber.MethodPost}, httpsecurity.MCPAuthorizePath, guard,
		browser(model.MCPConsentViewMediaType, renderMCPConsentView))
	app.Get(httpsecurity.MCPUserGrantsPath, guard, browser(model.MCPUserGrantsViewMediaType, renderMCPUserGrantsView))
	app.Post(httpsecurity.MCPUserGrantsPath, guard, forward)
	app.Post(httpsecurity.MCPTokenPath, guard, forward)
	app.Post(httpsecurity.MCPRevokePath, guard, forward)
	app.Post(httpsecurity.MCPMachineClientsPath, guard, forward)
	app.Delete(httpsecurity.MCPMachineClientsPath+"/:client_id", guard, forward)
	app.All(httpsecurity.MCPResourcePath, guard, func(c fiber.Ctx) error {
		if !httpsecurity.MCPExactResourcePath(c) {
			return c.SendStatus(fiber.StatusNotFound)
		}
		if len(c.BodyRaw()) > httpsecurity.MCPMaxEnvelopeBytes {
			return c.SendStatus(fiber.StatusRequestEntityTooLarge)
		}
		return forward(c)
	})
}

func renderMCPConsentView(c fiber.Ctx) error {
	var view model.MCPConsentView
	data := c.Response().Body()
	if len(data) > 64*1024 || json.Unmarshal(data, &view) != nil {
		return apierror.InternalServerError()
	}
	switch {
	case c.Method() == fiber.MethodGet && view.Prompt != nil && view.Prompt.ID != "" && view.CSRF != "" && view.Callback == "":
		c.Response().ResetBody()
		c.Type("html", "utf-8")
		query, err := url.ParseQuery(string(c.Request().URI().QueryString()))
		if err != nil {
			return apierror.InternalServerError()
		}
		query.Del(httpsecurity.MCPAccountOnlyQuery)
		query.Del(httpsecurity.MCPInstanceInventoryQuery)
		resume := url.URL{Path: httpsecurity.MCPAuthorizePath, RawQuery: query.Encode()}
		workspace := url.URL{Path: "/workspace", RawQuery: url.Values{"return_to": {resume.String()}}.Encode()}
		accountURL := ""
		if view.Prompt.Organization != "" || view.Prompt.InstanceInventory {
			query.Set(httpsecurity.MCPAccountOnlyQuery, "1")
			resume.RawQuery = query.Encode()
			accountURL = resume.String()
		}
		instanceURL := ""
		if view.Prompt.CanSelectInstanceInventory && !view.Prompt.InstanceInventory {
			query.Del(httpsecurity.MCPAccountOnlyQuery)
			query.Set(httpsecurity.MCPInstanceInventoryQuery, "1")
			resume.RawQuery = query.Encode()
			instanceURL = resume.String()
		}
		return views.MCPConsentPage(*view.Prompt, httpsecurity.MCPAuthorizePath, view.CSRF, workspace.String(), accountURL, instanceURL).Render(c.Context(), c.Response().BodyWriter())
	case c.Method() == fiber.MethodPost && view.Prompt == nil && view.CSRF == "":
		callback, err := url.Parse(view.Callback)
		if err != nil || (callback.Scheme != "https" && callback.Scheme != "http") || callback.Hostname() == "" || callback.User != nil {
			return apierror.InternalServerError()
		}
		c.Response().ResetBody()
		c.Type("html", "utf-8")
		return views.MCPConsentContinuation(view.Callback).Render(c.Context(), c.Response().BodyWriter())
	default:
		return apierror.InternalServerError()
	}
}

func renderMCPUserGrantsView(c fiber.Ctx) error {
	var view model.MCPUserGrantsView
	body := c.Response().Body()
	if len(body) > 256*1024 || json.Unmarshal(body, &view) != nil || view.CSRF == "" {
		return apierror.InternalServerError()
	}
	c.Response().ResetBody()
	c.Type("html", "utf-8")
	return views.MCPUserGrantsPage(view).Render(c.Context(), c.Response().BodyWriter())
}
