package http

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/ptr"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcerefssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/environmentssvc"
	"github.com/Braidplane/braidplane-core/service/memberssvc"
	"github.com/Braidplane/braidplane-core/service/notificationsvc"
	"github.com/Braidplane/braidplane-core/service/odcscontractsvc"
	"github.com/Braidplane/braidplane-core/service/orgsvc"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/pipelinetriggersvc"
	"github.com/Braidplane/braidplane-core/service/pipelinewebhooksvc"
	"github.com/Braidplane/braidplane-core/service/projectssvc"
	"github.com/Braidplane/braidplane-core/service/proofreceiptsvc"
	"github.com/Braidplane/braidplane-core/service/protectedenv"
	"github.com/Braidplane/braidplane-core/service/rolessvc"
	"github.com/Braidplane/braidplane-core/service/runrecencysvc"
)

const (
	MCPCatalogVersion         = "1"
	mcpCatalogPageSize        = 8
	mcpMaxToolDefinitionBytes = 48 * 1024
	mcpMaxToolResultBytes     = 96 * 1024
	mcpEnvelopeAllowance      = 1024
)

var mcpToolName = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

// MCPToolRegistration lets a compiled distribution add a tool with an explicit
// Core authorization mapping. The preparer only binds arguments and selectors.
// The runtime checks the active tenant grant and policy before invoking Execute.
type MCPToolRegistration struct {
	Name, Description, PolicyOperation string
	InputSchema, OutputSchema          json.RawMessage
	Available                          func() bool
	Prepare                            func(json.RawMessage) (MCPInvocation, error)
}

// MCPInvocation holds the primary policy check and application adapter.
// Adapters with related resources must apply their usual remaining policy checks.
type MCPInvocation struct {
	CheckPurpose               string
	Action                     model.Action
	Resource                   model.Resource
	Target                     model.AuthorizationTarget
	CheckWriteAdmission        bool
	AdditionalChecks           []MCPAdditionalCheck
	Execute                    func(context.Context, slug.Slug) (any, error)
	inspectOwnPermissions      bool
	skipWriteAdmission         bool
	projectDataSourceBindings  bool
	auditDenied                func(context.Context, authorization.Input)
	inventoryAuditOrganization slug.Slug
}

// MCPAdditionalCheck checks another target under the same operation. Omitted
// actions and resources use the primary action and resource.
type MCPAdditionalCheck struct {
	Target             model.AuthorizationTarget
	Purpose            string
	Resource           model.Resource
	SkipWriteAdmission bool
	Action             model.Action
}

type mcpCatalogEntry struct {
	MCPToolRegistration
	tool           *mcp.Tool
	input, output  *jsonschema.Schema
	encodedSize    int
	definitionHash [sha256.Size]byte
}

type mcpPolicyInputKey struct{}

func mcpAuthorizedInput(ctx context.Context) (authorization.Input, error) {
	input, ok := ctx.Value(mcpPolicyInputKey{}).(authorization.Input)
	if !ok || input.OrgSlug == nil {
		return authorization.Input{}, xerror.Unexpected().Detail("MCP adapter is missing its authorized operation")
	}
	return input, nil
}

type mcpClientBudget struct {
	scope      string
	credential bool
}

type mcpCatalog struct {
	server        *mcp.Server
	clientBudgets map[string]mcpClientBudget
}

func (s *server) newMCPCatalog(extra []MCPToolRegistration) (*mcpCatalog, error) {
	contracts, err := PublicMCPToolContracts()
	if err != nil {
		return nil, err
	}
	entries, err := compileMCPCatalog(append(s.bindCoreMCPTools(contracts), extra...))
	if err != nil {
		return nil, err
	}
	server := mcp.NewServer(&mcp.Implementation{Name: "braidplane", Version: mcpProductVersion()}, &mcp.ServerOptions{
		SupportedProtocolVersions: mcpProtocolVersions,
		Capabilities:              &mcp.ServerCapabilities{Tools: &mcp.ToolCapabilities{}, Resources: &mcp.ResourceCapabilities{}},
		SetCacheable: func(_ context.Context, _ mcp.Request, cache *mcp.Cacheable) {
			cache.CacheScope = "private"
		},
	})
	skills, err := registerMCPSkills(server, entries)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		err := addMCPTool(server, entry.tool, func(ctx context.Context, req *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			return s.callMCPTool(ctx, entry, req), nil
		})
		if err != nil {
			return nil, err
		}
	}
	server.AddReceivingMiddleware(func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			switch method {
			case "resources/list":
				return skills.listResources(ctx, entries, req.(*mcp.ListResourcesRequest).Params)
			case "tools/list":
				list := req.(*mcp.ListToolsRequest)
				cursor := ""
				if list.Params != nil {
					cursor = list.Params.Cursor
				}
				envelope, err := jsonrpc.EncodeMessage(&jsonrpc.Response{ID: list.ID})
				if err != nil {
					return nil, &jsonrpc.Error{Code: -32603, Message: "Invalid MCP catalog request identifier"}
				}
				return listMCPTools(ctx, entries, cursor, mcpMaxResultBytes-len(envelope)-mcpEnvelopeAllowance)
			default:
				result, err := next(ctx, method, req)
				if err != nil {
					return result, err
				}
				switch info := result.(type) {
				case *mcp.DiscoverResult:
					if req.(*mcp.ServerRequest[*mcp.DiscoverParams]).ProtocolVersion() == mcpModern {
						info.Capabilities.AddExtension("io.modelcontextprotocol/skills", nil)
					}
					info.Instructions = skills.instructions(ctx, entries)
				case *mcp.InitializeResult:
					info.Instructions = skills.instructions(ctx, entries)
				}
				return result, nil
			}
		}
	})
	// Use the registered REST route even when a distribution adds another name for an operation.
	byOperation := make(map[string]mcpClientBudget)
	for _, tool := range contracts {
		if scope, credential := backendExpensiveOperation(tool.Contract.Method, tool.Contract.Path); scope != "" {
			byOperation[tool.Operation] = mcpClientBudget{scope, credential}
		}
	}
	budgets := make(map[string]mcpClientBudget)
	for _, entry := range entries {
		if budget, ok := byOperation[entry.PolicyOperation]; ok {
			budgets[entry.Name] = budget
		}
	}
	return &mcpCatalog{server: server, clientBudgets: budgets}, nil
}

func mcpRunFailureInstructions(ctx context.Context, entries []mcpCatalogEntry) string {
	if !mcpToolsListed(ctx, entries, "list_pipeline_runs", "read_run_progress") {
		return ""
	}
	return "Why did last night's run fail? Use list_pipeline_runs then read_run_progress.\n" +
		"Use the selected project_slug and environment_slug. Filter runs with query.status set to failed. " +
		"Follow next_cursor with query.cursor and match started_at to the requested time window and time zone. " +
		"If multiple runs match, ask which to inspect. Read progress for the selected run_slug. " +
		"While has_more is true, use next_after_event as query.after_event to find later events. " +
		"Cite the run, failed step, and recorded failure category when available."
}

func addMCPTool(server *mcp.Server, tool *mcp.Tool, call mcp.ToolHandler) (err error) {
	// The SDK reports malformed extension schemas by panicking during registration.
	defer func() {
		if recovered := recover(); recovered != nil {
			err = xerror.Unexpected().Detailf("register MCP tool %q: %v", tool.Name, recovered)
		}
	}()
	server.AddTool(tool, call)
	return nil
}

func compileMCPCatalog(definitions []MCPToolRegistration) ([]mcpCatalogEntry, error) {
	entries := make([]mcpCatalogEntry, 0, len(definitions))
	names := make(map[string]bool, len(definitions))
	for _, def := range definitions {
		if !mcpToolName.MatchString(def.Name) || names[def.Name] || def.Description == "" || def.Prepare == nil {
			return nil, xerror.Unexpected().Detailf("invalid or duplicate MCP tool %q", def.Name)
		}
		if authorization.DelegationScopeKey(authorization.SourceDelegatedUser, def.PolicyOperation) == "" &&
			authorization.DelegationScopeKey(authorization.SourceDelegatedMachine, def.PolicyOperation) == "" &&
			authorization.DelegationScopeKey(authorization.SourceDelegatedAccount, def.PolicyOperation) == "" &&
			authorization.DelegationScopeKey(authorization.SourceDelegatedInstance, def.PolicyOperation) == "" {
			return nil, xerror.Unexpected().Detailf("MCP tool %q has no delegated policy mapping", def.Name)
		}
		names[def.Name] = true
		entry := mcpCatalogEntry{MCPToolRegistration: def}
		var err error
		entry.input, err = compileMCPObject(def.InputSchema)
		if err != nil {
			return nil, xerror.Wrapf("MCP tool %q input: %w", def.Name, err)
		}
		entry.output, err = compileMCPObject(def.OutputSchema)
		if err != nil {
			return nil, xerror.Wrapf("MCP tool %q output: %w", def.Name, err)
		}
		entry.tool = &mcp.Tool{
			Name: def.Name, Description: def.Description,
			InputSchema: json.RawMessage(bytes.Clone(def.InputSchema)), OutputSchema: json.RawMessage(bytes.Clone(def.OutputSchema)),
		}
		encoded, err := json.Marshal(entry.tool)
		if err != nil || len(encoded) > mcpMaxToolDefinitionBytes {
			return nil, xerror.Unexpected().Detailf("MCP tool %q exceeds the definition size limit", def.Name)
		}
		entry.encodedSize = len(encoded) + 1 // Include the separator between definitions.
		entry.definitionHash = sha256.Sum256(encoded)
		entries = append(entries, entry)
	}
	slices.SortFunc(entries, func(a, b mcpCatalogEntry) int { return strings.Compare(a.Name, b.Name) })
	return entries, nil
}

func compileMCPObject(raw json.RawMessage) (*jsonschema.Schema, error) {
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return nil, xerror.Wrapf("decode MCP JSON Schema: %w", err)
	}
	object, ok := doc.(map[string]any)
	if !ok || object["type"] != "object" || object["$schema"] != "https://json-schema.org/draft/2020-12/schema" {
		return nil, xerror.Unexpected().Detail("expected a JSON Schema 2020-12 object")
	}
	c := jsonschema.NewCompiler()
	c.AssertFormat()
	c.UseLoader(jsonschema.SchemeURLLoader{})
	const location = "https://braidplane.invalid/mcp/tool.schema.json"
	if err := c.AddResource(location, doc); err != nil {
		return nil, xerror.Wrapf("register MCP JSON Schema: %w", err)
	}
	compiled, err := c.Compile(location)
	if err != nil {
		return nil, xerror.Wrapf("compile MCP JSON Schema: %w", err)
	}
	return compiled, nil
}

func (entry mcpCatalogEntry) available() bool {
	return entry.Available == nil || entry.Available()
}

func (entry mcpCatalogEntry) listed(ctx context.Context) bool {
	return entry.available() && authorization.DelegatedOperationInScope(ctx, entry.PolicyOperation)
}

func mcpToolsListed(ctx context.Context, entries []mcpCatalogEntry, names ...string) bool {
	for _, name := range names {
		if !slices.ContainsFunc(entries, func(entry mcpCatalogEntry) bool {
			return entry.Name == name && entry.listed(ctx)
		}) {
			return false
		}
	}
	return true
}

func listMCPTools(ctx context.Context, entries []mcpCatalogEntry, cursor string, budget int) (*mcp.ListToolsResult, error) {
	if len(cursor) > 96 {
		return nil, &jsonrpc.Error{Code: -32602, Message: "Invalid MCP catalog cursor"}
	}
	visible := make([]*mcpCatalogEntry, 0, len(entries))
	definitions := make([]byte, 0, len(entries)*sha256.Size)
	for i := range entries {
		entry := &entries[i]
		if entry.listed(ctx) {
			visible = append(visible, entry)
			definitions = append(definitions, entry.definitionHash[:]...)
		}
	}
	digest := sha256.Sum256(definitions)
	cursorPrefix := MCPCatalogVersion + ":" + base64.RawURLEncoding.EncodeToString(digest[:]) + ":"
	start := 0
	if cursor != "" {
		data, err := base64.RawURLEncoding.DecodeString(cursor)
		index, ok := strings.CutPrefix(string(data), cursorPrefix)
		position, indexErr := strconv.Atoi(index)
		if err != nil || !ok || indexErr != nil || position < 1 || position >= len(visible) {
			return nil, &jsonrpc.Error{Code: -32602, Message: "Invalid MCP catalog cursor"}
		}
		start = position
	}
	result := &mcp.ListToolsResult{
		Cacheable: mcp.Cacheable{CacheScope: "private"},
		Tools:     make([]*mcp.Tool, 0, mcpCatalogPageSize),
	}
	for i, entry := range visible[start:] {
		if len(result.Tools) == mcpCatalogPageSize || entry.encodedSize > budget {
			if len(result.Tools) == 0 {
				return nil, &jsonrpc.Error{Code: -32603, Message: "MCP catalog response exceeded the size limit"}
			}
			result.NextCursor = base64.RawURLEncoding.EncodeToString([]byte(cursorPrefix + strconv.Itoa(start+i)))
			break
		}
		result.Tools = append(result.Tools, entry.tool)
		budget -= entry.encodedSize
	}
	return result, nil
}

func (s *server) callMCPTool(ctx context.Context, entry mcpCatalogEntry, req *mcp.CallToolRequest) (result *mcp.CallToolResult) {
	principal, ok := ctx.Value(mcpPrincipalKey{}).(authorization.DelegatedPrincipal)
	var auditOrganization slug.Slug
	if authorization.DelegationScopeKey(authorization.SourceDelegatedInstance, entry.PolicyOperation) != "" {
		var actor model.EventActor
		if ok {
			actor = principal.EventActor()
		}
		defer func() {
			auditMCPInventory(ctx, entry.PolicyOperation, actor, auditOrganization, result != nil && !result.IsError)
		}()
	}
	if !ok || !authorization.DelegatedOperationInScope(ctx, entry.PolicyOperation) {
		return mcpToolError(apierror.CodeAuthForbidden, "Permission denied")
	}
	if !entry.available() {
		return mcpToolError("MCP_CAPABILITY_UNAVAILABLE", "This tool is unavailable on this installation")
	}
	raw := req.Params.Arguments
	if len(raw) == 0 {
		raw = json.RawMessage("{}")
	}
	budget := mcpBudgetForTool(entry.Name)
	if len(raw) > budget.request || req.Params.RequestState != "" || len(req.Params.InputResponses) != 0 {
		return mcpToolError(apierror.CodeValidationFailed, "Arguments do not match the tool schema")
	}
	if err := validateRawMCPArguments(entry.PolicyOperation, raw); err != nil {
		return mcpToolError(apierror.CodeValidationFailed, "Invalid tool arguments")
	}
	arguments, err := mcpToolArguments(entry.input, raw, entry.PolicyOperation)
	if err != nil {
		message := xerror.PublicDetail(err)
		if message == "" {
			message = "Arguments do not match the tool schema"
		}
		return mcpToolError(apierror.CodeValidationFailed, message)
	}
	invocation, err := entry.Prepare(arguments)
	if err != nil || (invocation.Execute == nil && !invocation.inspectOwnPermissions) {
		return mcpToolError(apierror.CodeValidationFailed, "Invalid tool arguments")
	}
	deadline := time.Now().Add(mcpRequestTimeout)
	inbound, _ := ctx.Value(mcpInboundContextKey{}).(context.Context)
	if inbound != nil {
		if original, ok := inbound.Deadline(); ok {
			deadline = original
		}
	}
	ctx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	if inbound != nil {
		//nolint:contextcheck // The legacy SDK detaches the request context from inbound cancellation.
		defer context.AfterFunc(inbound, cancel)()
	}
	if s.authorizationService == nil {
		return mcpToolError(apierror.CodeInternalServerError, "Authorization is unavailable")
	}
	policyInput := authorization.Input{
		Operation: entry.PolicyOperation, Source: principal.Source(), OrgSlug: &principal.Organization,
		UserSlug: principal.User, APIKeySlug: principal.APIKey, Action: invocation.Action,
		Resource: invocation.Resource, Target: invocation.Target, CheckPurpose: invocation.CheckPurpose,
		ProjectDataSourceBindings: invocation.projectDataSourceBindings,
	}
	if principal.Organization == "" {
		policyInput.OrgSlug = nil
	}
	if policyInput.Source == authorization.SourceDelegatedAccount {
		policyInput.ResourceOwnerSlug = &principal.User
	}
	writeAdmission := !invocation.inspectOwnPermissions && (invocation.CheckWriteAdmission ||
		invocation.Action != model.Read && !invocation.skipWriteAdmission)
	if writeAdmission && policyInput.OrgSlug != nil && s.admissionService == nil {
		return mcpToolError("MCP_CAPABILITY_UNAVAILABLE", "This tool is unavailable on this installation")
	}
	auditOrganization = invocation.inventoryAuditOrganization
	value, err := s.executeMCPInvocation(ctx, policyInput, invocation, writeAdmission)
	if err != nil {
		return safeMCPToolError(err)
	}
	output, err := json.Marshal(value)
	if err != nil {
		return mcpToolError(apierror.CodeInternalServerError, "Tool result could not be returned")
	}
	if len(output) > budget.result {
		message := "Tool result exceeds the MCP size limit"
		switch entry.Name {
		case mcpInspectODCSRevisionTool:
			message = "Use get_odcs_revision for canonical JSON or the authorized REST inspection for complete coverage"
		case mcpListODCSRevisionsTool:
			message = "Retry with a smaller limit to read revision metadata"
		default:
			switch entry.PolicyOperation {
			case "introspectDataSourceSchema":
				message = "Use get_cached_data_source_schema_page to read this cached schema in pages"
			case "executeQuery":
				message = "The query returned more data than MCP can deliver. If you have query history read permission, check the Core REST history for a retained result."
			case "listOrganizationGitLabRepositories":
				message = "Use the authorized Core REST GitLab repository list for an inventory that exceeds the MCP response limit. The list supports up to 1,000 repositories."
			case "listDataSourceProviderRepositories":
				message = "Use the authorized Core REST repository list for this data source when its inventory exceeds the MCP response limit."
			case "listAlertDeliveryAttempts":
				message = "Split notification_slugs or lower limit_per_notification and retry"
			case "exportSecurityAuditEvents":
				message = errMCPAuditExportTooLarge.Message()
			case "getSnowflakeOnboarding":
				message = "Use the authorized Snowflake onboarding REST endpoint to retrieve the full script."
			}
		}
		return mcpToolError("MCP_RESULT_TOO_LARGE", message)
	}
	if !validMCPValue(entry.output, output) {
		return mcpToolError(apierror.CodeInternalServerError, "Tool result could not be returned")
	}
	return mcpStructuredResult(output, req.ID, budget.response)
}

func (s *server) executeMCPInvocation(ctx context.Context, policyInput authorization.Input, invocation MCPInvocation, writeAdmission bool) (any, error) {
	if invocation.inspectOwnPermissions {
		return s.inspectMCPEffectivePermissions(ctx, policyInput)
	}
	ctxBeforeAuthorization := ctx
	ctx, err := s.authorizeRequest(ctx, policyInput, writeAdmission)
	if err != nil {
		if invocation.auditDenied != nil {
			invocation.auditDenied(ctxBeforeAuthorization, policyInput)
		}
		return nil, err
	}
	for _, check := range invocation.AdditionalChecks {
		input := policyInput
		input.Target, input.CheckPurpose = check.Target, check.Purpose
		if check.Resource != model.ResourceUnknown && check.Resource != input.Resource {
			input.Resource = check.Resource
			input.ProjectDataSourceBindings = false
		}
		if check.Action != model.Unknown {
			input.Action = check.Action
		}
		input.ProjectDataSourceBindings = input.ProjectDataSourceBindings && check.Target.Kind != "datasources"
		ctx, err = s.authorizeRequest(ctx, input, invocation.CheckWriteAdmission && !check.SkipWriteAdmission)
		if err != nil {
			if invocation.auditDenied != nil {
				invocation.auditDenied(ctxBeforeAuthorization, input)
			}
			return nil, err
		}
	}
	ctx = context.WithValue(ctx, mcpPolicyInputKey{}, policyInput)
	return invocation.Execute(ctx, ptr.Value(policyInput.OrgSlug))
}

func mcpStructuredResult(output []byte, id jsonrpc.ID, responseLimit int) *mcp.CallToolResult {
	text := string(output)
	encodedText, textErr := json.Marshal(text)
	encodedID, idErr := json.Marshal(id.Raw())
	const envelopeAllowance = 256
	if textErr != nil || idErr != nil || len(output)+len(encodedText)+len(encodedID)+envelopeAllowance > responseLimit {
		text = "See structuredContent for the complete result."
	}
	return &mcp.CallToolResult{StructuredContent: json.RawMessage(output), Content: []mcp.Content{&mcp.TextContent{Text: text}}}
}

func mcpToolArguments(schema *jsonschema.Schema, raw json.RawMessage, operation string) (json.RawMessage, error) {
	value, err := validatedMCPValue(schema, raw)
	if err != nil {
		return nil, xerror.ValidationFailed().WithPublicDetail(mcpArgumentDetail(schema, operation, value, err))
	}
	switch operation {
	case "createQuery", "updateQuery", "updateDataSource", "compilePipelineVersion", "savePipelineDraft", "compileOperationalProofReceipt", "setProofObservationPolicy", "verifyGoogleWorkspaceFiles":
		value, err = normalizeMCPIntegers(schema, value, operation == "savePipelineDraft")
		if err != nil {
			return nil, err
		}
	}
	// Bind the validated JSON value so typed decoding cannot merge repeated objects.
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil, xerror.Wrapf("encode validated MCP arguments: %w", err)
	}
	return encoded, nil
}

func validMCPValue(schema *jsonschema.Schema, raw []byte) bool {
	_, err := validatedMCPValue(schema, raw)
	return err == nil
}

func validatedMCPValue(schema *jsonschema.Schema, raw []byte) (any, error) {
	value, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil || !mcpNumbersWithinBounds(value) {
		return nil, xerror.ValidationFailed()
	}
	if err := schema.Validate(value); err != nil {
		return value, xerror.ValidationFailed().With(err)
	}
	return value, nil
}

func mcpNumbersWithinBounds(value any) bool {
	const maxNumericSize = 1024
	switch typed := value.(type) {
	case json.Number:
		text := typed.String()
		if len(text) > maxNumericSize {
			return false
		}
		if index := strings.IndexAny(text, "eE"); index >= 0 {
			exponent, err := strconv.Atoi(text[index+1:])
			return err == nil && exponent >= -maxNumericSize && exponent <= maxNumericSize
		}
	case []any:
		for _, element := range typed {
			if !mcpNumbersWithinBounds(element) {
				return false
			}
		}
	case map[string]any:
		for _, property := range typed {
			if !mcpNumbersWithinBounds(property) {
				return false
			}
		}
	}
	return true
}

func safeMCPToolError(err error) *mcp.CallToolResult {
	if xerror.Is(err, projectssvc.ErrDelegatedProjectGitCleanupUnavailable) {
		return mcpToolError("MCP_CAPABILITY_UNAVAILABLE", projectssvc.ErrDelegatedProjectGitCleanupUnavailable.Message())
	}
	if xerror.Is(err, errProofActivationUnavailable) {
		return mcpToolError("MCP_CAPABILITY_UNAVAILABLE", errProofActivationUnavailable.Message())
	}
	if xerror.Is(err, connector.ErrConnectorUnavailable) {
		return mcpToolError("MCP_CAPABILITY_UNAVAILABLE", "The requested connector method is unavailable on this installation")
	}
	if xerror.Is(err, pipelinesvc.ErrDeploymentPreviewUnavailable) {
		message := xerror.PublicDetail(err)
		if message == "" {
			message = pipelinesvc.ErrDeploymentPreviewUnavailable.Message()
		}
		return mcpToolError(pipelinesvc.ErrDeploymentPreviewUnavailable.Code(), message)
	}
	for _, reviewed := range []*xerror.Error{
		proofreceiptsvc.ErrObservationAuditUnavailable, proofreceiptsvc.ErrOperationalRetentionBusy,
		orgsvc.ErrOrganizationNotFound, orgsvc.ErrDeletionBlocked, orgsvc.ErrDeletionConflict,
		projectssvc.ErrProjectNotFound, projectssvc.ErrPipelineBackendProjectChanged, pipelinesvc.ErrPipelineRunNotFound,
		pipelinesvc.ErrPipelineDraftConflict, runrecencysvc.ErrRevisionConflict,
		pipelinesvc.ErrPipelineReconcileSourceChanged,
		pipelinesvc.ErrDeploymentPreviewDenied, pipelinesvc.ErrDeploymentPreviewStale, pipelinesvc.ErrTriggerPinReviewRequired, pipelinesvc.ErrProofReceiptLinkMismatch,
		pipelinesvc.ErrDeploymentArtifactUnavailable, datasourcerefssvc.ErrReviewedRefExpansionProtected,
		datasourcerefssvc.ErrReviewedRefExpansionBindingUnavailable,
		pipelinetriggersvc.ErrDelegatedTriggerActivation, pipelinetriggersvc.ErrDelegatedWebhookIssuance,
		pipelinetriggersvc.ErrWebhookTriggerRetainedRun, pipelinewebhooksvc.ErrReplayUnavailable,
		memberssvc.ErrCannotRemoveLastAdmin, memberssvc.ErrInvitationNotPending,
		rolessvc.ErrCannotDeleteDefaultRole,
		environmentssvc.ErrEnvironmentNotFound, environmentssvc.ErrProjectEnvironmentNotFound, environmentssvc.ErrSlugTaken,
		environmentssvc.ErrRuntimeVariableNotFound, environmentssvc.ErrEnvironmentSecretNotFound,
		environmentssvc.ErrProtectionChangeForbidden, protectedenv.ErrConfirmationRequired, xerror.AlreadyExists(xerror.RuntimeVariable),
		datasourcessvc.ErrDelegatedSchemaUnavailable, datasourcessvc.ErrGitLabBranchRepositoryBinding,
		credentialssvc.ErrGitLabGrantReconnectRequired, credentialssvc.ErrHubSpotGrantReconnectRequired, credentialssvc.ErrGoogleGrantReconnectRequired,
		credentialssvc.ErrHTTPGrantReconnectRequired, credentialssvc.ErrStripeGrantReconnectRequired, credentialssvc.ErrProviderGrantRevoked, credentialssvc.ErrProviderRefreshUnavailable,
		credentialssvc.ErrGitLabRepositoryGrantUnverified, credentialssvc.ErrGitLabRepositoryGrantExpired,
		odcscontractsvc.ErrImportConflict,
		notificationsvc.ErrDestinationDisabled, notificationsvc.ErrDestinationTestUnsupported,
		errCachedSchemaCursor, errMCPAuditExportTooLarge,
	} {
		if xerror.Is(err, reviewed) {
			return mcpToolError(reviewed.Code(), reviewed.Message())
		}
	}
	var apiErr *apierror.Error
	status := serviceErrorHTTPStatus(err)
	if xerror.As(err, &apiErr) {
		status = apiErr.HTTPStatus
	}
	switch status {
	case 400, 422:
		return mcpToolError(apierror.CodeValidationFailed, "Invalid tool arguments")
	case 401, 403:
		return mcpToolError(apierror.CodeAuthForbidden, "Permission denied")
	case 404:
		return mcpToolError("NOT_FOUND", "Resource not found")
	case 409:
		return mcpToolError("CONFLICT", "The operation conflicts with current state")
	case 429:
		return mcpToolError(apierror.CodeRateLimited, apierror.RateLimited().Message)
	default:
		return mcpToolError(apierror.CodeInternalServerError, "The operation could not be completed")
	}
}

func mcpToolError(code, message string) *mcp.CallToolResult {
	body, err := json.Marshal(struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}{code, message})
	if err != nil {
		body = []byte(`{"code":"INTERNAL_SERVER_ERROR","message":"Tool error could not be returned"}`)
	}
	return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: string(body)}}}
}
