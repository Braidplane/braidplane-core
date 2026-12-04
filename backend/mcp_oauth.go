package backend

import (
	"strings"

	"github.com/gofiber/fiber/v3"

	backendconfig "github.com/Braidplane/braidplane-core/config/backend"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	corehttp "github.com/Braidplane/braidplane-core/transport/http"
)

func registerMCPOAuth(app *fiber.App, cfg *backendconfig.Config, txm postgres.TransactionManager, sessionAuth fiber.Handler, admin corehttp.MCPMachineAdministrationConfig) (*mcpauthsvc.TokenService, error) {
	issuer, resource, err := cfg.MCPOAuthURLs()
	if err != nil || issuer == "" {
		return nil, err
	}
	clients := make([]mcpauthsvc.Client, 0, len(cfg.MCPOAuth.Clients))
	for _, client := range cfg.MCPOAuth.Clients {
		clients = append(clients, mcpauthsvc.Client{ID: client.ID, Name: client.Name, RedirectURIs: client.RedirectURIs})
	}
	deployment, err := mcpauthsvc.New(issuer, resource, clients)
	if err != nil {
		return nil, err
	}
	tokens, err := mcpauthsvc.NewTokenService(deployment, txm)
	if err != nil {
		return nil, err
	}

	authorize, err := corehttp.NewMCPOAuthConsentHandler(tokens, admin.Sessions,
		func(c fiber.Ctx, prompt model.MCPConsentPrompt, _, csrf string) error {
			return c.JSON(model.MCPConsentView{Prompt: &prompt, CSRF: csrf}, model.MCPConsentViewMediaType)
		}, func(c fiber.Ctx, callback string) error {
			return c.JSON(model.MCPConsentView{Callback: callback}, model.MCPConsentViewMediaType)
		})
	if err != nil {
		return nil, err
	}

	authority := strings.TrimSuffix(strings.TrimPrefix(issuer, "https://"), httpsecurity.MCPIssuerPath)
	app.Use([]string{httpsecurity.MCPIssuerPath, httpsecurity.MCPIssuerMetadataPath, httpsecurity.MCPResourceMetadataPath}, httpsecurity.MCPOAuthIngress(authority))
	app.Use([]string{httpsecurity.MCPAuthorizePath, httpsecurity.MCPUserGrantsPath, httpsecurity.MCPIssuerPath + "/organizations"}, sessionAuth)
	if err := corehttp.RegisterMCPOAuthRoutes(app, corehttp.MCPOAuthRoutesConfig{
		Tokens: tokens, Authorize: authorize, AbuseLimiter: admin.AbuseLimiter,
		RequestLimit: admin.RequestLimit, RequestWindow: admin.RequestWindow,
	}); err != nil {
		return nil, err
	}
	if err := corehttp.RegisterMCPUserGrantRoutes(app, tokens, admin.Sessions); err != nil {
		return nil, err
	}
	admin.Tokens = tokens
	if err := corehttp.RegisterMCPMachineAdministrationRoutes(app, admin); err != nil {
		return nil, err
	}
	return tokens, nil
}
