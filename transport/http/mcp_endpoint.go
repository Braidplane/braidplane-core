package http

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"mime"
	nethttp "net/http"
	"runtime/debug"
	"strings"
	"time"

	"github.com/gofiber/fiber/v3"
	"github.com/gofiber/fiber/v3/middleware/adaptor"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
)

const (
	mcpModern         = "2026-07-28"
	mcpLegacy         = "2025-11-25"
	mcpVersionHeader  = "Mcp-Protocol-Version"
	mcpMaxResultBytes = 256 * 1024
	mcpRequestTimeout = 15 * time.Second
)

var mcpProtocolVersions = []string{mcpModern, mcpLegacy}

type mcpEndpointConfig struct {
	authenticate        func(context.Context, string, string) (context.Context, authorization.DelegatedPrincipal, error)
	resource, discovery string
	limiter             httpsecurity.ReleasableAbuseLimiter
	requestLimit        int
	requestWindow       time.Duration
}

type mcpPrincipalKey struct{}

type mcpInboundContextKey struct{}

type mcpWireBudget struct{ request, result, response int }

func mcpBudgetForTool(name string) mcpWireBudget {
	budget := mcpWireBudget{httpsecurity.MCPMaxRequestBytes, mcpMaxToolResultBytes, mcpMaxResultBytes}
	switch name {
	case mcpCreateODCSRevisionTool:
		budget.request = httpsecurity.MCPMaxEnvelopeBytes
	case mcpGetODCSRevisionTool, mcpInspectODCSRevisionTool, mcpGetODCSArtifactTool, mcpListODCSRevisionsTool:
	case "get_snowflake_onboarding":
		// The setup script can repeat four 255-character identifiers across 100 grants.
		budget.result, budget.response = 768*1024, 1024*1024
		return budget
	default:
		return budget
	}
	// The schema_objects result can repeat the document's names and IDs. Reserve
	// bounded space for a second copy, revision metadata, and the escaped wire response.
	budget.result, budget.response = 2*1024*1024+8*1024, 8*1024*1024
	return budget
}

type mcpWireRequest struct {
	tool          string
	id            json.RawMessage
	responseLimit int
}

func (s *server) RegisterMCPEndpoint(app *fiber.App, authority string, tokens *mcpauthsvc.TokenService,
	limiter httpsecurity.ReleasableAbuseLimiter, requestLimit int, requestWindow time.Duration, extra []MCPToolRegistration,
) error {
	if app == nil || authority == "" || tokens == nil || tokens.Deployment() == nil || limiter == nil || requestLimit <= 0 || requestWindow <= 0 {
		return xerror.Unexpected().Detail("MCP endpoint requires HTTPS ingress, token service and abuse controls")
	}
	catalog, err := s.newMCPCatalog(extra)
	if err != nil {
		return err
	}
	discovery, resource := tokens.Deployment().ProtectedResourceDiscovery()
	cfg := mcpEndpointConfig{
		authenticate: tokens.AuthenticateResourceRequest, resource: resource.Resource, discovery: discovery,
		limiter: limiter, requestLimit: requestLimit, requestWindow: requestWindow,
	}
	httpsecurity.LimitMCPRequestBody(app)
	app.All(httpsecurity.MCPResourcePath, httpsecurity.MCPOAuthIngress(authority), newMCPEndpoint(cfg, catalog))
	return nil
}

func newMCPEndpoint(cfg mcpEndpointConfig, catalog *mcpCatalog) fiber.Handler {
	streamable := mcp.NewStreamableHTTPHandler(func(*nethttp.Request) *mcp.Server { return catalog.server }, &mcp.StreamableHTTPOptions{
		Stateless: true, JSONResponse: true, MaxRequestBodyBytes: httpsecurity.MCPMaxEnvelopeBytes,
		DisableLocalhostProtection:   true, // The fixed HTTPS ingress guard already validates Host and Origin.
		PropagateRequestCancellation: true,
	})
	handle := adaptor.HTTPHandlerWithContext(nethttp.HandlerFunc(func(w nethttp.ResponseWriter, r *nethttp.Request) {
		ctx, ok := adaptor.LocalContextFromHTTPRequest(r)
		if !ok {
			w.WriteHeader(nethttp.StatusInternalServerError)
			return
		}
		// Fiber's adaptor keeps the original request's Core context in its locals.
		streamable.ServeHTTP(w, r.WithContext(ctx)) //nolint:contextcheck // Reattach the same inbound request context after adapting Fiber.
	}))
	return func(c fiber.Ctx) error {
		defer c.Set(fiber.HeaderCacheControl, "private, no-store")
		if !httpsecurity.MCPExactResourcePath(c) {
			return c.SendStatus(fiber.StatusNotFound)
		}
		if c.Method() != fiber.MethodPost {
			c.Set(fiber.HeaderAllow, fiber.MethodPost)
			return c.SendStatus(fiber.StatusMethodNotAllowed)
		}
		if len(c.BodyRaw()) > httpsecurity.MCPMaxEnvelopeBytes {
			return c.SendStatus(fiber.StatusRequestEntityTooLarge)
		}
		media, _, err := mime.ParseMediaType(c.Get(fiber.HeaderContentType))
		if err != nil || media != fiber.MIMEApplicationJSON || c.Get(fiber.HeaderContentEncoding) != "" {
			return c.SendStatus(fiber.StatusUnsupportedMediaType)
		}
		if len(c.Request().URI().QueryString()) != 0 {
			return c.SendStatus(fiber.StatusBadRequest)
		}
		inbound, cancel := context.WithTimeout(c.Context(), mcpRequestTimeout)
		defer cancel()
		unauthorized := func() error {
			c.Set(fiber.HeaderWWWAuthenticate, `Bearer resource_metadata="`+cfg.discovery+`"`)
			return c.SendStatus(fiber.StatusUnauthorized)
		}
		token, ok := mcpBearer(c)
		if !ok {
			return unauthorized()
		}
		// Reserve before the token lookup so concurrent failures cannot bypass the limit.
		authBudget := httpsecurity.AbuseLimit{
			Scope: "auth.mcp_bearer", Key: "ip:" + c.IP(), Limit: cfg.requestLimit, Window: cfg.requestWindow,
		}
		reservation, err := cfg.limiter.Attempt(inbound, authBudget)
		if err != nil {
			return c.SendStatus(fiber.StatusServiceUnavailable)
		}
		if !reservation.Allowed {
			setAbuseRetryAfter(c, reservation.ResetAt)
			return c.SendStatus(fiber.StatusTooManyRequests)
		}
		ctx, principal, err := cfg.authenticate(inbound, token, cfg.resource)
		if xerror.Is(err, mcpauthsvc.ErrInvalidAccessToken) {
			return unauthorized()
		}
		if err != nil {
			return c.SendStatus(fiber.StatusServiceUnavailable)
		}
		source := principal.Source()
		if source == "" || principal.PrincipalID == "" || principal.Organization == "" &&
			source != authorization.SourceDelegatedAccount && source != authorization.SourceDelegatedInstance {
			return unauthorized()
		}
		if err := cfg.limiter.Release(inbound, authBudget, reservation.ResetAt); err != nil {
			return c.SendStatus(fiber.StatusServiceUnavailable)
		}
		ctx = context.WithValue(ctx, mcpInboundContextKey{}, inbound)
		control, _ := c.Locals(authorizedAbuseControlLocalKey).(*authorizedAbuseControl)
		if control != nil {
			ctx = context.WithValue(ctx, mcpAuthorizedAbuseControlKey{}, control)
		}
		c.SetContext(context.WithValue(ctx, mcpPrincipalKey{}, principal))
		wire, proceed, err := validateMCPWireRequest(c)
		if !proceed {
			return err
		}
		if budget, ok := catalog.clientBudgets[wire.tool]; ok {
			credentialMax := 0
			if control != nil {
				credentialMax = control.credentialMax
			}
			decision, err := cfg.limiter.Attempt(inbound, operationClientBudget(c.IP(), budget.scope, budget.credential,
				cfg.requestLimit, credentialMax, cfg.requestWindow))
			if err != nil {
				return c.SendStatus(fiber.StatusServiceUnavailable)
			}
			if !decision.Allowed {
				setAbuseRetryAfter(c, decision.ResetAt)
				return c.SendStatus(fiber.StatusTooManyRequests)
			}
		}
		if err := handle(c); err != nil {
			return err
		}
		return sanitizeMCPWireResponse(c, wire.id, wire.responseLimit)
	}
}

func mcpBearer(c fiber.Ctx) (string, bool) {
	headers := c.Request().Header.PeekAll(fiber.HeaderAuthorization)
	if len(headers) != 1 || len(headers[0]) > maxMCPOAuthAuthBytes {
		return "", false
	}
	parts := strings.Fields(string(headers[0]))
	if len(parts) != 2 || !strings.EqualFold(parts[0], "Bearer") {
		return "", false
	}
	return parts[1], true
}

func validateMCPWireRequest(c fiber.Ctx) (mcpWireRequest, bool, error) {
	fields, ok := readMCPMessage(c.BodyRaw())
	if !ok {
		if len(c.BodyRaw()) > httpsecurity.MCPMaxRequestBytes {
			return mcpWireRequest{}, false, c.SendStatus(fiber.StatusRequestEntityTooLarge)
		}
		if json.Valid(c.BodyRaw()) {
			return mcpWireRequest{}, false, mcpRPCError(c, 400, nil, -32600, "Invalid JSON-RPC request", nil)
		}
		return mcpWireRequest{}, false, mcpRPCError(c, 400, nil, -32700, "Invalid JSON-RPC message", nil)
	}
	var method, rpc string
	id := fields["id"]
	if !validMCPRequestID(id) {
		return mcpWireRequest{}, false, mcpRPCError(c, 400, nil, -32600, "Invalid JSON-RPC request", nil)
	}
	if json.Unmarshal(fields["method"], &method) != nil || method == "" ||
		json.Unmarshal(fields["jsonrpc"], &rpc) != nil || rpc != "2.0" {
		return mcpWireRequest{}, false, mcpRPCError(c, 400, id, -32600, "Invalid JSON-RPC request", nil)
	}
	for _, name := range []string{mcpVersionHeader, "Mcp-Method", "Mcp-Name"} {
		if len(c.Request().Header.PeekAll(name)) > 1 {
			return mcpWireRequest{}, false, mcpRPCError(c, 400, id, mcp.CodeHeaderMismatch, "MCP request headers do not match the message", nil)
		}
	}
	version := c.Get(mcpVersionHeader)
	if version != "" && version != mcpLegacy && version != mcpModern {
		return mcpWireRequest{}, false, unsupportedMCPVersion(c, id, version)
	}
	if version == "" && method != "initialize" {
		return mcpWireRequest{}, false, mcpRPCError(c, 400, id, mcp.CodeHeaderMismatch, "MCP-Protocol-Version is required", nil)
	}
	if header := c.Get("Mcp-Method"); version == mcpModern && (id != nil || header != "") && header != method {
		return mcpWireRequest{}, false, mcpRPCError(c, 400, id, mcp.CodeHeaderMismatch, "MCP request headers do not match the message", nil)
	}
	var params struct {
		Meta map[string]json.RawMessage `json:"_meta"`
		Name json.RawMessage            `json:"name"`
		URI  json.RawMessage            `json:"uri"`
	}
	var metaVersion string
	if json.Unmarshal(fields["params"], &params) == nil {
		_ = json.Unmarshal(params.Meta[mcp.MetaKeyProtocolVersion], &metaVersion)
	}
	var name string
	if method == "tools/call" && id != nil {
		_ = json.Unmarshal(params.Name, &name)
	}
	budget := mcpBudgetForTool(name)
	if len(c.BodyRaw()) > budget.request {
		return mcpWireRequest{}, false, c.SendStatus(fiber.StatusRequestEntityTooLarge)
	}
	if version == mcpModern && id != nil {
		// Check the mirror even for methods Core does not implement.
		switch method {
		case "tools/call", "prompts/get", "resources/read":
			nameValue := params.Name
			if method == "resources/read" {
				nameValue = params.URI
			}
			name := c.Request().Header.PeekAll("Mcp-Name")
			if len(name) != 1 || !matchesMCPName(string(name[0]), nameValue) {
				return mcpWireRequest{}, false, mcpRPCError(c, 400, id, mcp.CodeHeaderMismatch, "MCP request headers do not match the message", nil)
			}
		}
	}
	switch {
	case (metaVersion != "" || (version == mcpModern && id != nil)) && metaVersion != version:
		return mcpWireRequest{}, false, mcpRPCError(c, 400, id, mcp.CodeHeaderMismatch, "MCP request headers do not match the message", nil)
	case version == mcpModern && id != nil:
		capabilities := params.Meta[mcp.MetaKeyClientCapabilities]
		if len(capabilities) == 0 || capabilities[0] != '{' {
			return mcpWireRequest{}, false, mcpRPCError(c, 400, id, -32602, "MCP client capabilities metadata is required", nil)
		}
	}
	wire := mcpWireRequest{tool: name, id: id, responseLimit: budget.response}
	switch method {
	case "initialize", "notifications/initialized", "notifications/cancelled", "server/discover", "ping",
		"tools/list", "tools/call", "resources/list", "resources/templates/list", "resources/read":
		return wire, true, nil
	case "skills/list", "skills/get":
		if version == mcpModern {
			return wire, true, nil
		}
	}
	if id == nil {
		return mcpWireRequest{}, false, c.Status(fiber.StatusAccepted).Send(nil)
	}
	return mcpWireRequest{}, false, mcpRPCError(c, 404, id, -32601, "Method not found", nil)
}

func matchesMCPName(header string, raw json.RawMessage) bool {
	var value *string
	if json.Unmarshal(raw, &value) != nil || value == nil {
		return false
	}
	for i := 0; i < len(header); i++ {
		if c := header[i]; c != '\t' && (c < 0x20 || c > 0x7e) {
			return false
		}
	}
	if encoded, ok := strings.CutPrefix(header, "=?base64?"); ok {
		if encoded, ok := strings.CutSuffix(encoded, "?="); ok {
			decoded, err := base64.StdEncoding.DecodeString(encoded)
			return err == nil && string(decoded) == *value
		}
	}
	return header == *value
}

func validMCPRequestID(raw json.RawMessage) bool {
	if len(raw) == 0 || raw[0] == '"' {
		return true
	}
	var number json.Number
	if json.Unmarshal(raw, &number) != nil {
		return false
	}
	// The SDK stores numeric IDs as signed 64-bit integers.
	_, err := number.Int64()
	return err == nil
}

func readMCPMessage(body []byte) (map[string]json.RawMessage, bool) {
	dec := json.NewDecoder(bytes.NewReader(body))
	if start, err := dec.Token(); err != nil || start != json.Delim('{') {
		return nil, false
	}
	fields := make(map[string]json.RawMessage, 4)
	for dec.More() {
		field, err := dec.Token()
		if err != nil {
			return nil, false
		}
		name, ok := field.(string)
		if !ok || fields[name] != nil || (name != "id" && name != "method" && name != "params" && name != "jsonrpc") {
			return nil, false
		}
		var value json.RawMessage
		if err := dec.Decode(&value); err != nil {
			return nil, false
		}
		fields[name] = value
	}
	if _, err := dec.Token(); err != nil {
		return nil, false
	}
	_, err := dec.Token()
	return fields, xerror.Is(err, io.EOF)
}

type mcpWireError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    any    `json:"data,omitempty"`
}

func mcpRPCError(c fiber.Ctx, status int, id json.RawMessage, code int, message string, data any) error {
	var body bytes.Buffer
	encoder := json.NewEncoder(&body)
	// JSON is served directly. Disabling HTML escapes keeps the reflected ID within its request size.
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(struct {
		JSONRPC string          `json:"jsonrpc"`
		ID      json.RawMessage `json:"id,omitempty"`
		Error   mcpWireError    `json:"error"`
	}{"2.0", id, mcpWireError{code, message, data}}); err != nil {
		return xerror.Wrapf("encode MCP error: %w", err)
	}
	return c.Status(status).Type("json").Send(body.Bytes())
}

func unsupportedMCPVersion(c fiber.Ctx, id json.RawMessage, requested string) error {
	// Echo only a revision-shaped value. Other header and metadata values can
	// contain credentials and never belong in the error body.
	if len(requested) != len(mcpModern) {
		requested = ""
	} else if _, err := time.Parse(time.DateOnly, requested); err != nil {
		requested = ""
	}
	return mcpRPCError(c, 400, id, mcp.CodeUnsupportedProtocolVersion, "Unsupported MCP protocol version",
		mcp.UnsupportedProtocolVersionData{Supported: mcpProtocolVersions, Requested: requested})
}

func sanitizeMCPWireResponse(c fiber.Ctx, id json.RawMessage, limit int) error {
	status := c.Response().StatusCode()
	body := c.Response().Body()
	if len(body) > limit {
		return mcpRPCError(c, 500, id, -32603, "MCP response exceeded the size limit", nil)
	}
	if status == fiber.StatusAccepted && len(body) == 0 {
		return nil
	}
	var reply struct {
		Error *struct{ Code int } `json:"error"`
	}
	if json.Unmarshal(body, &reply) != nil {
		if status >= 400 && status < 500 {
			return mcpRPCError(c, status, id, -32600, "Invalid MCP request", nil)
		}
		return mcpRPCError(c, 500, id, -32603, "MCP request failed", nil)
	}
	if reply.Error == nil {
		return nil
	}
	switch reply.Error.Code {
	case mcp.CodeHeaderMismatch:
		return mcpRPCError(c, status, id, mcp.CodeHeaderMismatch, "MCP request headers do not match the message", nil)
	case mcp.CodeUnsupportedProtocolVersion:
		return unsupportedMCPVersion(c, id, c.Get(mcpVersionHeader))
	case -32601:
		return mcpRPCError(c, status, id, -32601, "Method not found", nil)
	case -32602:
		return mcpRPCError(c, status, id, -32602, "Invalid MCP parameters or unknown tool, resource or skill", nil)
	default:
		return mcpRPCError(c, status, id, reply.Error.Code, "MCP request failed", nil)
	}
}

func mcpProductVersion() string {
	if build, ok := debug.ReadBuildInfo(); ok {
		if build.Main.Version != "" && build.Main.Version != "(devel)" {
			return build.Main.Version
		}
		for _, setting := range build.Settings {
			if setting.Key == "vcs.revision" {
				return "development+" + setting.Value
			}
		}
	}
	return "development"
}
