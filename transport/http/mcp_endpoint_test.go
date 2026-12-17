package http

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gofiber/fiber/v3"
	"github.com/modelcontextprotocol/go-sdk/jsonrpc"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	testfakes "github.com/Braidplane/braidplane-core/pkg/testutil/fakes"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	"github.com/Braidplane/braidplane-core/service/orgsvc"
	"github.com/Braidplane/braidplane-core/service/projectssvc"
)

const mcpFixtureMeta = `"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{},"io.modelcontextprotocol/clientInfo":{"name":"fixture","version":"1"}}`

type mcpFixtureProjects struct {
	projectssvc.Service
	calls    int
	t        *testing.T
	deadline time.Time
}

func (s *mcpFixtureProjects) GetProject(ctx context.Context, org, project slug.Slug) (*model.Project, error) {
	s.calls++
	if !s.deadline.IsZero() {
		deadline, ok := ctx.Deadline()
		assert.True(s.t, ok)
		assert.Equal(s.t, s.deadline, deadline)
	}
	assert.Equal(s.t, slug.Slug("first"), org)
	assert.Equal(s.t, slug.Slug("visible"), project)
	assert.NotEmpty(s.t, reqctx.AuditOperation(ctx))
	assert.Equal(s.t, model.UserEventActor("member"), reqctx.AuditActor(ctx))
	at := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	return &model.Project{Slug: project, Name: "Visible project", Timestamps: model.Timestamps{CreatedAt: at, UpdatedAt: at}}, nil
}

func (s *server) coreMCPTools() ([]MCPToolRegistration, error) {
	contracts, err := PublicMCPToolContracts()
	if err != nil {
		return nil, err
	}
	return s.bindCoreMCPTools(contracts), nil
}

func TestMCPInvalidExtensionToolHeaderReturnsError(t *testing.T) {
	s := &server{}
	_, err := s.newMCPCatalog([]MCPToolRegistration{{
		Name: "fixture_number_header", Description: "Synthetic fixture", PolicyOperation: "getProject",
		InputSchema:  json.RawMessage(`{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","properties":{"value":{"type":"number","x-mcp-header":"Fixture"}}}`),
		OutputSchema: json.RawMessage(`{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object"}`),
		Prepare:      func(json.RawMessage) (MCPInvocation, error) { return MCPInvocation{}, nil },
	}})
	require.ErrorContains(t, err, "register MCP tool \"fixture_number_header\"")
}

func TestMCPSchemaBoundsNumbers(t *testing.T) {
	schema, err := compileMCPObject([]byte(`{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","properties":{"values":{"type":"array","items":{"type":"integer","minimum":0}}}}`))
	require.NoError(t, err)
	require.True(t, validMCPValue(schema, []byte(`{"values":[1.0,1e2]}`)))
	require.False(t, validMCPValue(schema, []byte(`{"values":[1.5]}`)))
	args, err := mcpToolArguments(schema, json.RawMessage(`{"values":[2],"values":[1.0,1e2]}`), "")
	require.NoError(t, err)
	require.JSONEq(t, `{"values":[1,100]}`, string(args))
	require.Equal(t, 1, strings.Count(string(args), `"values"`))
	require.False(t, validMCPValue(schema, []byte(`{"values":[`+strings.Repeat("1", 1025)+`]}`)))
}

func TestMCPArgumentDetailBoundsAndRedaction(t *testing.T) {
	t.Parallel()
	schema, err := compileMCPObject([]byte(`{
		"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object",
		"properties":{
			"list":{"type":"array","items":{"type":"integer"}},
			"labels":{"type":"object","additionalProperties":{"type":"integer"}}
		}
	}`))
	require.NoError(t, err)
	raw := `{"list":[` + strings.Repeat(`"private-canary",`, 99) + `false]}`
	_, err = mcpToolArguments(schema, []byte(raw), "")
	require.Error(t, err)
	message := xerror.PublicDetail(err)
	require.Contains(t, message, "list[0] must be of type integer")
	require.Equal(t, 4, strings.Count(message, "list["))
	require.NotContains(t, message, "private-canary")

	for _, input := range []string{
		`{"labels":{"private-canary":"private-value"}}`,
		`{"list":[1e9999]}`,
		`{"list":`,
	} {
		_, err = mcpToolArguments(schema, []byte(input), "")
		require.Error(t, err)
		require.Empty(t, xerror.PublicDetail(err))
	}
}

func TestMCPQueryStatementsNormalizeDeclaredIntegers(t *testing.T) {
	contracts, err := PublicMCPToolContracts()
	require.NoError(t, err)
	for _, tool := range contracts {
		if tool.Operation != "createQuery" && tool.Operation != "updateQuery" {
			continue
		}
		t.Run(tool.Name, func(t *testing.T) {
			schema, err := compileMCPObject(tool.Contract.InputSchema)
			require.NoError(t, err)
			path := `{"ds_slug":"fixture"}`
			if tool.Operation == "updateQuery" {
				path = `{"ds_slug":"fixture","query_slug":"fixture"}`
			}
			for _, test := range []struct {
				statement string
				want      []string
			}{
				{`{"type":"stripe","object_type":"customers","limit":2e1}`, []string{`"limit":20`}},
				{`{"type":"google_workspace","resource":"spreadsheet","operation":"read","spreadsheet_id":"synthetic-sheet","worksheet_id":1.0,"range":"A1:B2"}`, []string{`"worksheet_id":1`}},
				{`{"type":"mongodb","collection":"fixture","operation":"find","filter":{"limit":1.0},"projection":{"rank":1e0}}`, []string{`"limit":1.0`, `"rank":1`}},
				{`{"type":"http","method":"POST","path":"/fixture","acknowledgement":{"status_codes":[2e2],"success":[{"path":"count","equals":1.0}]}}`, []string{`"status_codes":[200]`, `"equals":1.0`}},
				{`{"type":"http","method":"GET","path":"/fixture","pagination":{"records_path":"items","cursor_param":"cursor","next_cursor_path":"next","max_pages":2.0,"timeout_seconds":3.0}}`, []string{`"max_pages":2`, `"timeout_seconds":3`}},
			} {
				raw := fmt.Appendf(nil, `{"path":%s,"body":{"name":"Fixture","query_statement":%s}}`, path, test.statement)
				bound, err := mcpToolArguments(schema, raw, tool.Operation)
				require.NoError(t, err, "%s", test.statement)
				var args struct {
					Body api.NewQuery `json:"body"`
				}
				require.NoError(t, json.Unmarshal(bound, &args))
				data, err := buildQueryData(args.Body.QueryStatement, nil, nil)
				require.NoError(t, err)
				var saved queryDataJSON
				require.NoError(t, json.Unmarshal(data, &saved))
				for _, field := range test.want {
					require.Regexp(t, regexp.QuoteMeta(field)+`[,}]`, saved.Statement)
				}
			}
			postPage := `{"type":"http","method":"POST","path":"/fixture","pagination":{"records_path":"items","cursor_param":"cursor","next_cursor_path":"next","max_pages":2,"timeout_seconds":3}}`
			invalid := fmt.Appendf(nil, `{"path":%s,"body":{"name":"Fixture","query_statement":%s}}`, path, postPage)
			_, err = mcpToolArguments(schema, invalid, tool.Operation)
			require.Error(t, err)
		})
	}
}

func TestMCPAccountCatalogFiltersByGrantAndInstallation(t *testing.T) {
	at := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	users := &fakeUsersService{GetUserBySlugFn: func(_ context.Context, user slug.Slug) (*model.User, error) {
		return &model.User{Slug: user, VerifiedAt: at}, nil
	}}
	members := &fakeMembersService{DeclineMyMemberInvitationFn: func(_ context.Context, user, org, invitation slug.Slug, actor model.EventActor) (*model.MemberInvitation, error) {
		assert.Equal(t, slug.Slug("member"), user)
		assert.Equal(t, slug.Slug("first"), org)
		assert.Equal(t, slug.Slug("invited"), invitation)
		assert.Equal(t, model.UserEventActor(user), actor)
		return &model.MemberInvitation{
			Slug: invitation, OrganizationSlug: org, Email: "member@example.test", Role: "visitor",
			Status: model.MemberInvitationStatusDeclined, ExpiresAt: at.Add(time.Hour), LastSentAt: at,
			Timestamps: model.Timestamps{CreatedAt: at, UpdatedAt: at},
		}, nil
	}}
	policy, err := authorization.New(users, nil)
	require.NoError(t, err)
	s := &server{usersService: users, membersService: members, orgService: &fakeOrgService{}, authorizationService: policy}
	definitions, err := s.coreMCPTools()
	require.NoError(t, err)
	entries, err := compileMCPCatalog(definitions)
	require.NoError(t, err)
	principal := authorization.DelegatedPrincipal{User: "member", PrincipalID: "user:1"}
	revalidate := func(context.Context, postgres.DBTX) error { return nil }
	reader := authorization.WithDelegatedPrincipal(t.Context(), principal, authorization.ReadOnlyAccountDelegationScopeKeys(), revalidate)
	list, err := listMCPTools(reader, entries, "", mcpMaxResultBytes)
	require.NoError(t, err)
	require.Len(t, list.Tools, 3)
	require.Equal(t, "get_user_profile", list.Tools[0].Name)
	require.Equal(t, "list_my_organizations", list.Tools[1].Name)
	require.Equal(t, "list_my_pending_member_invitations", list.Tools[2].Name)
	require.Empty(t, list.NextCursor)
	writer := authorization.WithDelegatedPrincipal(t.Context(), principal, authorization.DelegationScopeKeys(principal.Source()), revalidate)
	list, err = listMCPTools(writer, entries, "", mcpMaxResultBytes)
	require.NoError(t, err)
	require.Len(t, list.Tools, 6)
	require.Equal(t, "create_organization", list.Tools[0].Name)
	require.Equal(t, "decline_my_member_invitation", list.Tools[1].Name)
	require.Equal(t, "update_user_profile", list.Tools[5].Name)
	i := slices.IndexFunc(entries, func(entry mcpCatalogEntry) bool { return entry.Name == "decline_my_member_invitation" })
	require.GreaterOrEqual(t, i, 0)
	request := &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{
		Arguments: json.RawMessage(`{"path":{"slug":"first","invitation_slug":"invited"}}`),
	}}
	writer = context.WithValue(writer, mcpPrincipalKey{}, principal)
	result := s.callMCPTool(writer, entries[i], request)
	require.False(t, result.IsError, "%+v", result.Content)
	s.orgService, s.membersService = nil, nil
	list, err = listMCPTools(writer, entries, "", mcpMaxResultBytes)
	require.NoError(t, err)
	require.Len(t, list.Tools, 2)
	require.Equal(t, "get_user_profile", list.Tools[0].Name)
	require.Equal(t, "update_user_profile", list.Tools[1].Name)
	s.frontendURL = "https://core.example.test"
	list, err = listMCPTools(writer, entries, "", mcpMaxResultBytes)
	require.NoError(t, err)
	require.Len(t, list.Tools, 3)
	require.Equal(t, "prepare_email_mfa_change", list.Tools[1].Name)
	require.Equal(t, "update_user_profile", list.Tools[2].Name)
	require.Contains(t, list.Tools[2].Description, list.Tools[1].Name)
	require.Contains(t, list.Tools[2].Description, "browser session for the same account")
}

func TestMCPStreamableHTTP(t *testing.T) {
	projects := &mcpFixtureProjects{t: t}
	bootstrapCalls := 0
	pipelines := &fakePipelinesService{BootstrapCheckpointsFn: func(ctx context.Context, org, project, environment, pipeline, request slug.Slug, confirmation *slug.Slug, actor model.EventActor, input map[string]any, seeds map[slug.Slug]json.RawMessage) error {
		bootstrapCalls++
		assert.Equal(t, []slug.Slug{"first", "visible", "prod", "users-sync", "bootstrap-001"}, []slug.Slug{org, project, environment, pipeline, request})
		if assert.NotNil(t, confirmation) {
			assert.Equal(t, "prod", confirmation.String())
		}
		assert.Equal(t, exactRuntimeInputFixture(), input["items"])
		assert.Equal(t, `{"value":9007199254740993}`, string(seeds["source"]))
		assert.Equal(t, model.UserEventActor("member"), actor)
		assert.NotEmpty(t, reqctx.AuditOperation(ctx))
		return nil
	}}
	policy, err := authorization.New(nil, func(_ context.Context, org, user, key slug.Slug, target model.AuthorizationTarget) (model.AuthorizationFacts, error) {
		if target.Kind == "deployed_pipelines" {
			return model.AuthorizationFacts{
				Valid:          org == "first" && user == "member" && key == "" && target.ProjectSlug == "visible" && target.EnvironmentSlug == "prod" && target.Slug == "users-sync",
				OrganizationID: "1", PrincipalID: "member:1", TargetID: "pipelines:3",
				Bindings: []model.AuthorizationBinding{{Scope: "resource", ScopeID: "pipelines:3", Permissions: []string{"pipelines:update"}}},
			}, nil
		}
		if target.Slug == "policy-unavailable" {
			return model.AuthorizationFacts{}, xerror.Unexpected().Detail("synthetic-secret-provider-detail")
		}
		return model.AuthorizationFacts{
			Valid:          org == "first" && user == "member" && key == "" && target.Slug == "visible",
			OrganizationID: "1", PrincipalID: "member:1", TargetID: "projects:2",
			Bindings: []model.AuthorizationBinding{{Scope: "resource", ScopeID: "projects:2", Permissions: []string{"projects:read"}}},
		}, nil
	})
	require.NoError(t, err)
	s := &server{projectsService: projects, pipelinesService: pipelines, authorizationService: policy, admissionService: &testfakes.AdmissionService{}}
	catalog, err := s.newMCPCatalog(nil)
	require.NoError(t, err)
	cfg := mcpEndpointConfig{
		authenticate: func(ctx context.Context, token, resource string) (context.Context, authorization.DelegatedPrincipal, error) {
			assert.Equal(t, "https://core.example.test/api/mcp", resource)
			if token != "fixture" && token != "fixture-read-only" {
				return ctx, authorization.DelegatedPrincipal{}, mcpauthsvc.ErrInvalidAccessToken
			}
			projects.deadline, _ = ctx.Deadline()
			principal := authorization.DelegatedPrincipal{Organization: "first", User: "member", PrincipalID: "member:1"}
			scopes := authorization.DelegationScopeKeys(principal.Source())
			if token == "fixture-read-only" {
				scopes = authorization.ReadOnlyUserDelegationScopeKeys()
			}
			ctx = authorization.WithDelegatedPrincipal(ctx, principal, scopes,
				func(context.Context, postgres.DBTX) error { return nil })
			return ctx, principal, nil
		},
		resource: "https://core.example.test/api/mcp", discovery: "https://core.example.test/.well-known/oauth-protected-resource/api/mcp",
		limiter: httpsecurity.NewMemoryAbuseLimiter(), requestLimit: 100, requestWindow: time.Minute,
	}
	app := fiber.New(fiber.Config{TrustProxy: true, TrustProxyConfig: fiber.TrustProxyConfig{Proxies: []string{"0.0.0.0"}}})
	withAudit := func(c fiber.Ctx) error {
		c.SetContext(reqctx.WithAuditOperation(c.Context(), "mcp-fixture"))
		return c.Next()
	}
	app.Use(withAudit)
	app.All(httpsecurity.MCPResourcePath, httpsecurity.MCPOAuthIngress("core.example.test"), newMCPEndpoint(cfg, catalog))

	call := func(method, name, project string, modern bool) string {
		meta := ""
		if modern {
			meta = "," + mcpFixtureMeta
		}
		return `{"jsonrpc":"2.0","id":9,"method":"` + method + `","params":{"name":"` + name + `","arguments":{"path":{"project_slug":"` + project + `"}}` + meta + `}}`
	}
	const bootstrapTool = "bootstrap_pipeline_checkpoints"
	const bootstrapArgs = `"arguments":{"path":{"project_slug":"visible","environment_slug":"prod","pipeline_slug":"users-sync"},"body":{"request_slug":"bootstrap-001","protected_environment_confirmation":"prod","input":{"items":[9007199254740993,{"values":[1.234567890123456789,1.25e-3,"9007199254740993",null]}]},"source_seeds":{"source":{"value":9007199254740993}}}}`
	const legacyBootstrap = `{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"` + bootstrapTool + `",` + bootstrapArgs + `}}`
	const modernBootstrap = `{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"` + bootstrapTool + `",` + bootstrapArgs + `,` + mcpFixtureMeta + `}}`
	const initialize = `{"jsonrpc":"2.0","id":2,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"fixture","version":"1"}}}`
	const discover = `{"jsonrpc":"2.0","id":1,"method":"server/discover","params":{` + mcpFixtureMeta + `}}`
	const list = `{"jsonrpc":"2.0","id":3,"method":"tools/list","params":{` + mcpFixtureMeta + `}}`
	for _, tc := range []struct {
		name, protocol, method, mirror, body, token, origin, contains string
		status                                                        int
		queries, bootstraps                                           int
	}{
		{name: "modern discovery", protocol: mcpModern, method: "server/discover", body: discover, token: "fixture", status: 200, contains: `"supportedVersions":["2026-07-28","2025-11-25"]`},
		{name: "modern list", protocol: mcpModern, method: "tools/list", body: list, token: "fixture", status: 200, contains: `"name":"bootstrap_pipeline_checkpoints"`},
		{name: "modern typed read", protocol: mcpModern, method: "tools/call", mirror: "get_project", body: call("tools/call", "get_project", "visible", true), token: "fixture", status: 200, contains: `"resultType":"complete"`, queries: 1},
		{name: "modern typed read with encoded name", protocol: mcpModern, method: "tools/call", mirror: "=?base64?Z2V0X3Byb2plY3Q=?=", body: call("tools/call", "get_project", "visible", true), token: "fixture", status: 200, contains: "Visible project", queries: 1},
		{name: "modern typed read requires a name mirror", protocol: mcpModern, method: "tools/call", body: call("tools/call", "get_project", "visible", true), token: "fixture", status: 400, contains: `-32020`},
		{name: "legacy initialize", body: initialize, token: "fixture", status: 200, contains: `"protocolVersion":"2025-11-25"`},
		{name: "legacy initialize negotiates the supported revision", body: strings.Replace(initialize, mcpLegacy, "2025-06-18", 1), token: "fixture", status: 200, contains: `"protocolVersion":"2025-11-25"`},
		{name: "modern cancellation without method header", protocol: mcpModern, body: `{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1}}`, token: "fixture", status: 202},
		{name: "modern cancellation with mismatched method header", protocol: mcpModern, method: "notifications/initialized", body: `{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":1}}`, token: "fixture", status: 400, contains: `-32020`},
		{name: "legacy initialized", protocol: mcpLegacy, body: `{"jsonrpc":"2.0","method":"notifications/initialized"}`, token: "fixture", status: 202},
		{name: "legacy typed read", protocol: mcpLegacy, body: call("tools/call", "get_project", "visible", false), token: "fixture", status: 200, contains: `"structuredContent":`, queries: 1},
		{name: "modern checkpoint bootstrap", protocol: mcpModern, method: "tools/call", mirror: bootstrapTool, body: modernBootstrap, token: "fixture", status: 200, contains: `"structuredContent":{}`, bootstraps: 1},
		{name: "legacy checkpoint bootstrap", protocol: mcpLegacy, body: legacyBootstrap, token: "fixture", status: 200, contains: `"structuredContent":{}`, bootstraps: 1},
		{name: "deny bootstrap without change consent", protocol: mcpModern, method: "tools/call", mirror: bootstrapTool, body: modernBootstrap, token: "fixture-read-only", status: 200, contains: "AUTH_FORBIDDEN"},
		{name: "deny bootstrap of sibling deployment", protocol: mcpModern, method: "tools/call", mirror: bootstrapTool, body: strings.Replace(modernBootstrap, "users-sync", "other-sync", 1), token: "fixture", status: 200, contains: "AUTH_FORBIDDEN"},
		{name: "legacy without version", body: call("tools/call", "get_project", "visible", false), token: "fixture", status: 400, contains: `-32020`},
		{name: "unsupported revision", protocol: "2025-03-26", body: initialize, token: "fixture", status: 400, contains: `-32022`},
		{name: "malformed", protocol: mcpModern, method: "tools/list", body: `{"jsonrpc":`, token: "fixture", status: 400, contains: `-32700`},
		{name: "modern catalog is private", protocol: mcpModern, method: "tools/list", body: list, token: "fixture", status: 200, contains: `"cacheScope":"private"`},
		{name: "large supported ID is exact", protocol: mcpModern, method: "tools/list", body: strings.Replace(list, `"id":3`, `"id":9223372036854775807`, 1), token: "fixture", status: 200, contains: `"id":9223372036854775807`},
		{name: "out of range numeric ID", protocol: mcpModern, method: "tools/list", body: strings.Replace(list, `"id":3`, `"id":9223372036854775808`, 1), token: "fixture", status: 400, contains: `-32600`},
		{name: "malformed method preserves request ID", protocol: mcpModern, body: `{"jsonrpc":"2.0","id":17,"method":3}`, token: "fixture", status: 400, contains: `"id":17,"error":{"code":-32600`},
		{name: "duplicate request field", protocol: mcpModern, method: "tools/list", body: `{"jsonrpc":"2.0","id":9,"method":"tools/list","method":"server/discover"}`, token: "fixture", status: 400, contains: `-32600`},
		{name: "invalid ID is never reflected", protocol: mcpModern, method: "tools/list", body: `{"jsonrpc":"2.0","id":{"secret":"synthetic-secret-id"},"method":"tools/list"}`, token: "fixture", status: 400, contains: `-32600`},
		{name: "request bound", protocol: mcpModern, method: "tools/list", body: strings.Repeat("x", httpsecurity.MCPMaxRequestBytes+1), token: "fixture", status: 413},
		{name: "batch", protocol: mcpModern, method: "server/discover", body: "[" + discover + "]", token: "fixture", status: 400, contains: `-32600`},
		{name: "name mismatch is redacted", protocol: mcpModern, method: "tools/call", mirror: "synthetic-secret-header", body: call("tools/call", "get_project", "visible", true), token: "fixture", status: 400, contains: `-32020`},
		{name: "modern version mirror is required", protocol: mcpModern, method: "tools/list", body: `{"jsonrpc":"2.0","id":3,"method":"tools/list","params":{"_meta":{"io.modelcontextprotocol/clientCapabilities":{}}}}`, token: "fixture", status: 400, contains: `-32020`},
		{name: "metadata version mismatch", protocol: mcpLegacy, method: "tools/call", mirror: "get_project", body: call("tools/call", "get_project", "visible", true), token: "fixture", status: 400, contains: `-32020`},
		{name: "unavailable method with conflicting version metadata", protocol: mcpModern, method: "subscriptions/listen", body: `{"jsonrpc":"2.0","id":4,"method":"subscriptions/listen","params":{` + strings.Replace(mcpFixtureMeta, mcpModern, mcpLegacy, 1) + `}}`, token: "fixture", status: 400, contains: `-32020`},
		{name: "unavailable method with missing required metadata", protocol: mcpModern, method: "subscriptions/listen", body: `{"jsonrpc":"2.0","id":4,"method":"subscriptions/listen","params":{"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28"}}}`, token: "fixture", status: 400, contains: `-32602`},
		{name: "no subscriptions", protocol: mcpModern, method: "subscriptions/listen", body: `{"jsonrpc":"2.0","id":4,"method":"subscriptions/listen","params":{` + mcpFixtureMeta + `}}`, token: "fixture", status: 404, contains: `-32601`},
		{name: "unknown resource is unavailable", protocol: mcpModern, method: "resources/read", mirror: "fixture://resource", body: `{"jsonrpc":"2.0","id":4,"method":"resources/read","params":{"uri":"fixture://resource",` + mcpFixtureMeta + `}}`, token: "fixture", status: 400, contains: `-32602`},
		{name: "resource reads require a name mirror", protocol: mcpModern, method: "resources/read", body: `{"jsonrpc":"2.0","id":4,"method":"resources/read","params":{"uri":"fixture://resource",` + mcpFixtureMeta + `}}`, token: "fixture", status: 400, contains: `-32020`},
		{name: "resource URI requires Base64 encoding for non-ASCII", protocol: mcpModern, method: "resources/read", mirror: "fixture://résumé", body: `{"jsonrpc":"2.0","id":4,"method":"resources/read","params":{"uri":"fixture://résumé",` + mcpFixtureMeta + `}}`, token: "fixture", status: 400, contains: `-32020`},
		{name: "resource URI decodes a Base64 name mirror", protocol: mcpModern, method: "resources/read", mirror: "=?base64?" + base64.StdEncoding.EncodeToString([]byte("fixture://résumé")) + "?=", body: `{"jsonrpc":"2.0","id":4,"method":"resources/read","params":{"uri":"fixture://résumé",` + mcpFixtureMeta + `}}`, token: "fixture", status: 400, contains: `-32602`},
		{name: "encoded name mirror for an unavailable prompt", protocol: mcpModern, method: "prompts/get", mirror: "=?base64?Zml4dHVyZQ==?=", body: `{"jsonrpc":"2.0","id":4,"method":"prompts/get","params":{"name":"fixture",` + mcpFixtureMeta + `}}`, token: "fixture", status: 404, contains: `-32601`},
		{name: "foreign origin", protocol: mcpModern, method: "server/discover", body: discover, token: "fixture", origin: "https://other.example.test", status: 403},
		{name: "missing token", protocol: mcpModern, method: "server/discover", body: discover, status: 401},
		{name: "invalid token", protocol: mcpModern, method: "server/discover", body: discover, token: "synthetic-secret-token", status: 401},
		{name: "deny related project", protocol: mcpModern, method: "tools/call", mirror: "get_project", body: call("tools/call", "get_project", "hidden", true), token: "fixture", status: 200, contains: "AUTH_FORBIDDEN"},
		{name: "unavailable policy", protocol: mcpModern, method: "tools/call", mirror: "get_project", body: call("tools/call", "get_project", "policy-unavailable", true), token: "fixture", status: 200, contains: "INTERNAL_SERVER_ERROR"},
		{name: "invalid typed inputs", protocol: mcpModern, method: "tools/call", mirror: "get_project", body: call("tools/call", "get_project", "invalid/selector", true), token: "fixture", status: 200, contains: "VALIDATION_FAILED"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), fiber.MethodPost, "http://backend.test/api/mcp", strings.NewReader(tc.body))
			req.Header.Set("Accept", "application/json, text/event-stream")
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-Forwarded-Host", "core.example.test")
			req.Header.Set("X-Forwarded-Proto", "https")
			for key, val := range map[string]string{mcpVersionHeader: tc.protocol, "Mcp-Method": tc.method, "Mcp-Name": tc.mirror, "Origin": tc.origin} {
				if val != "" {
					req.Header.Set(key, val)
				}
			}
			if tc.token != "" {
				req.Header.Set("Authorization", "Bearer "+tc.token)
			}
			n := projects.calls
			beforeBootstrap := bootstrapCalls
			res, err := app.Test(req)
			require.NoError(t, err)
			body, err := io.ReadAll(res.Body)
			require.NoError(t, err)
			require.NoError(t, res.Body.Close())
			require.Equal(t, tc.status, res.StatusCode, "%s", body)
			require.Contains(t, string(body), tc.contains)
			if tc.name == "malformed" {
				require.NotContains(t, string(body), `"id":`)
			}
			require.NotContains(t, string(body), "synthetic-secret-")
			require.NotContains(t, res.Header.Get("Content-Type"), "text/event-stream")
			if tc.status != 403 {
				require.Equal(t, "private, no-store", res.Header.Get("Cache-Control"))
			}
			require.Equal(t, tc.queries, projects.calls-n)
			require.Equal(t, tc.bootstraps, bootstrapCalls-beforeBootstrap)
		})
	}
	t.Run("REST and MCP share the authorized organization budget", func(t *testing.T) {
		limiter := httpsecurity.NewMemoryAbuseLimiter()
		limited := fiber.New(fiber.Config{ErrorHandler: apierror.Middleware()})
		limited.Use(newBackendSecurityMiddleware(backendSecurityConfig{
			abuseLimiter: limiter, expensiveTenantMax: 1, expensiveWindow: time.Minute,
		}))
		limited.Post("/fixture", func(c fiber.Ctx) error {
			return chargeAuthorizedOrganizationAbuseControl(c, "first", "pipeline.reconcile", false)
		})
		tools := mcp.NewServer(&mcp.Implementation{Name: "authorized-abuse-fixture", Version: "1"}, nil)
		tools.AddTool(&mcp.Tool{Name: "fixture_charge", InputSchema: json.RawMessage(`{"type":"object"}`)}, func(ctx context.Context, _ *mcp.CallToolRequest) (*mcp.CallToolResult, error) {
			if err := chargeMCPOrganizationAbuseControl(ctx, "first", "pipeline.reconcile"); err != nil {
				return safeMCPToolError(err), nil
			}
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: "charged"}}}, nil
		})
		mcpConfig := cfg
		mcpConfig.limiter = limiter
		limited.Use(httpsecurity.MCPResourcePath, NewMCPOrganizationAbuseMiddleware(nil, limiter, 1, 1, time.Minute))
		limited.All(httpsecurity.MCPResourcePath, newMCPEndpoint(mcpConfig, &mcpCatalog{server: tools}))
		callMCP := func(want string) {
			t.Helper()
			payload := `{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"fixture_charge","arguments":{},` + mcpFixtureMeta + `}}`
			req := httptest.NewRequestWithContext(t.Context(), fiber.MethodPost, httpsecurity.MCPResourcePath, strings.NewReader(payload))
			req.Header.Set("Accept", "application/json, text/event-stream")
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer fixture")
			req.Header.Set(mcpVersionHeader, mcpModern)
			req.Header.Set("Mcp-Method", "tools/call")
			req.Header.Set("Mcp-Name", "fixture_charge")
			res, err := limited.Test(req)
			require.NoError(t, err)
			body, err := io.ReadAll(res.Body)
			require.NoError(t, err)
			require.NoError(t, res.Body.Close())
			require.Equal(t, fiber.StatusOK, res.StatusCode, "%s", body)
			require.Contains(t, string(body), want)
		}
		callMCP("charged")
		rest, err := limited.Test(httptest.NewRequestWithContext(t.Context(), fiber.MethodPost, "/fixture", nil))
		require.NoError(t, err)
		require.NoError(t, rest.Body.Close())
		require.Equal(t, fiber.StatusTooManyRequests, rest.StatusCode)
		callMCP(apierror.CodeRateLimited)
	})
	t.Run("credential mutation shares the lower REST tenant budget", func(t *testing.T) {
		limiter := httpsecurity.NewMemoryAbuseLimiter()
		ctx := context.WithValue(t.Context(), mcpAuthorizedAbuseControlKey{}, &authorizedAbuseControl{
			limiter: limiter, logger: slog.New(slog.DiscardHandler), expensiveTenantMax: 3, credentialMax: 1, expensiveWindow: time.Minute,
		})
		require.NoError(t, chargeMCPOrganizationAbuseControl(ctx, "first", "credential.mutation"))
		var refusal *apierror.Error
		require.ErrorAs(t, chargeMCPOrganizationAbuseControl(ctx, "first", "credential.mutation"), &refusal)
		require.Equal(t, apierror.CodeRateLimited, refusal.Code)
		control := &authorizedAbuseControl{limiter: limiter, credentialMax: 1, expensiveWindow: time.Minute}
		decision, err := control.attempt(ctx, "organization:first", "credential.mutation", true)
		require.NoError(t, err)
		require.False(t, decision.Allowed)
		require.NoError(t, chargeMCPOrganizationAbuseControl(ctx, "second", "credential.mutation"))
	})
	t.Run("failed bearer attempts block further lookups before authentication", func(t *testing.T) {
		local := cfg
		local.limiter, local.requestLimit = httpsecurity.NewMemoryAbuseLimiter(), 2
		lookups := 0
		local.authenticate = func(ctx context.Context, token, resource string) (context.Context, authorization.DelegatedPrincipal, error) {
			lookups++
			return cfg.authenticate(ctx, token, resource)
		}
		limited := fiber.New()
		limited.All(httpsecurity.MCPResourcePath, newMCPEndpoint(local, catalog))
		request := func(token string, status int) {
			t.Helper()
			req := httptest.NewRequestWithContext(t.Context(), fiber.MethodPost, httpsecurity.MCPResourcePath, strings.NewReader(initialize))
			req.Header.Set("Accept", "application/json, text/event-stream")
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer "+token)
			res, err := limited.Test(req)
			require.NoError(t, err)
			require.NoError(t, res.Body.Close())
			require.Equal(t, status, res.StatusCode)
			if status == fiber.StatusTooManyRequests {
				require.NotEmpty(t, res.Header.Get("Retry-After"))
			}
		}
		request("invalid", 401)
		request("fixture", 200)
		request("another", 401)
		request("blocked", 429)
		require.Equal(t, 3, lookups)
	})
	t.Run("discovery is free and operation budgets are shared with REST", func(t *testing.T) {
		limiter := httpsecurity.NewMemoryAbuseLimiter()
		limited := fiber.New(fiber.Config{ErrorHandler: apierror.Middleware()})
		limited.Use(newBackendSecurityMiddleware(backendSecurityConfig{
			abuseLimiter: limiter, expensiveClientMax: 2, credentialMax: 1, expensiveWindow: time.Minute,
		}))
		limited.Use(withAudit)
		limited.Post("/organizations/first/projects/visible/environments/dev/pipelines/demo\\:execute", func(c fiber.Ctx) error {
			return c.SendStatus(fiber.StatusNoContent)
		})
		local := cfg
		local.limiter, local.requestLimit = limiter, 2
		limited.All(httpsecurity.MCPResourcePath, newMCPEndpoint(local, catalog))
		request := func(path, body string, status int) {
			t.Helper()
			req := httptest.NewRequestWithContext(t.Context(), fiber.MethodPost, path, strings.NewReader(body))
			req.Header.Set("Accept", "application/json, text/event-stream")
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Authorization", "Bearer fixture")
			if strings.Contains(body, mcpModern) {
				req.Header.Set(mcpVersionHeader, mcpModern)
				req.Header.Set("Mcp-Method", "tools/call")
				req.Header.Set("Mcp-Name", "refresh_data_source_provider_grant")
			} else {
				req.Header.Set(mcpVersionHeader, mcpLegacy)
			}
			res, err := limited.Test(req)
			require.NoError(t, err)
			require.NoError(t, res.Body.Close())
			require.Equal(t, status, res.StatusCode)
			if status == fiber.StatusTooManyRequests {
				require.NotEmpty(t, res.Header.Get("Retry-After"))
			}
		}
		const run = "/organizations/first/projects/visible/environments/dev/pipelines/demo:execute"
		const page = `{"jsonrpc":"2.0","id":3,"method":"tools/list","params":{}}`
		for range 26 {
			request(httpsecurity.MCPResourcePath, page, 200)
		}
		request(run, "", 204)
		// Invalid arguments still cost a client attempt, as they do on REST.
		execute := call("tools/call", "execute_pipeline", "visible", false)
		request(httpsecurity.MCPResourcePath, execute, 200)
		request(run, "", 429)
		request(httpsecurity.MCPResourcePath, execute, 429)
		refresh := call("tools/call", "refresh_data_source_provider_grant", "visible", true)
		request(httpsecurity.MCPResourcePath, refresh, 200)
		request(httpsecurity.MCPResourcePath, refresh, 429)
		request(httpsecurity.MCPResourcePath, page, 200)
		request(httpsecurity.MCPResourcePath, call("tools/call", "get_project", "visible", false), 200)
	})
}

func TestMCPRuntimeCatalogRechecksAvailability(t *testing.T) {
	s := &server{projectsService: &mcpFixtureProjects{t: t}}
	tools, err := s.coreMCPTools()
	require.NoError(t, err)
	entries, err := compileMCPCatalog(tools)
	require.NoError(t, err)
	principal := authorization.DelegatedPrincipal{Organization: "first", User: "member", PrincipalID: "member:1"}
	ctx := authorization.WithDelegatedPrincipal(t.Context(), principal, authorization.DelegationScopeKeys(principal.Source()),
		func(context.Context, postgres.DBTX) error { return nil })
	ctx = context.WithValue(ctx, mcpPrincipalKey{}, principal)
	first, err := listMCPTools(ctx, entries, "", mcpMaxResultBytes)
	require.NoError(t, err)
	require.Len(t, first.Tools, 2)
	require.Equal(t, "get_project", first.Tools[0].Name)
	s.projectsService = nil
	second, err := listMCPTools(ctx, entries, "", mcpMaxResultBytes)
	require.NoError(t, err)
	require.Empty(t, second.Tools)
	i := slices.IndexFunc(entries, func(entry mcpCatalogEntry) bool { return entry.Name == "get_project" })
	require.GreaterOrEqual(t, i, 0)
	stale := s.callMCPTool(ctx, entries[i], nil)
	encoded, err := json.Marshal(stale)
	require.NoError(t, err)
	require.Contains(t, string(encoded), "MCP_CAPABILITY_UNAVAILABLE")
	_, err = compileMCPCatalog(append(tools, tools[0]))
	require.ErrorContains(t, err, "duplicate MCP tool")
	tools[0].PolicyOperation = "unmapped"
	_, err = compileMCPCatalog(tools)
	require.ErrorContains(t, err, "no delegated policy mapping")
}

func TestMCPCatalogPagesAndPublicReference(t *testing.T) {
	s := &server{projectsService: &mcpFixtureProjects{t: t}}
	definitions, err := s.coreMCPTools()
	require.NoError(t, err)
	public, err := PublicMCPToolContracts()
	require.NoError(t, err)
	require.Len(t, public, len(definitions))
	for i, tool := range definitions {
		require.Equal(t, tool.Name, public[i].Name)
		require.Equal(t, tool.Description, public[i].Contract.Description)
		require.JSONEq(t, string(tool.InputSchema), string(public[i].Contract.InputSchema))
		require.JSONEq(t, string(tool.OutputSchema), string(public[i].Contract.OutputSchema))
	}
	i := slices.IndexFunc(definitions, func(tool MCPToolRegistration) bool { return tool.Name == "get_project" })
	require.GreaterOrEqual(t, i, 0)
	optionalAvailable := true
	for n := range mcpCatalogPageSize {
		owned := definitions[i]
		owned.Name = fmt.Sprintf("distribution_project_%d", n)
		if n == 0 {
			owned.Available = func() bool { return optionalAvailable }
		}
		definitions = append(definitions, owned)
	}
	entries, err := compileMCPCatalog(definitions)
	require.NoError(t, err)
	principal := authorization.DelegatedPrincipal{Organization: "first", User: "member", PrincipalID: "member:1"}
	ctx := authorization.WithDelegatedPrincipal(t.Context(), principal,
		[]string{authorization.DelegationScopeKey(principal.Source(), "getProject")},
		func(context.Context, postgres.DBTX) error { return nil })
	first, err := listMCPTools(ctx, entries, "", mcpMaxResultBytes)
	require.NoError(t, err)
	require.Len(t, first.Tools, mcpCatalogPageSize)
	encodedFirst, err := json.Marshal(first.Tools[0])
	require.NoError(t, err)
	constrained, err := listMCPTools(ctx, entries, "", len(encodedFirst)+1)
	require.NoError(t, err)
	require.Len(t, constrained.Tools, 1)
	require.NotEmpty(t, constrained.NextCursor)
	continued, err := listMCPTools(ctx, entries, constrained.NextCursor, mcpMaxResultBytes)
	require.NoError(t, err)
	require.NotEmpty(t, continued.Tools)
	require.NotEqual(t, constrained.Tools[0].Name, continued.Tools[0].Name)
	require.NotEmpty(t, first.NextCursor)
	second, err := listMCPTools(ctx, entries, first.NextCursor, mcpMaxResultBytes)
	require.NoError(t, err)
	require.Len(t, second.Tools, 1)
	require.Equal(t, "get_project", second.Tools[0].Name)
	require.Empty(t, second.NextCursor)
	t.Run("changed installation availability", func(t *testing.T) {
		optionalAvailable = false
		t.Cleanup(func() { optionalAvailable = true })
		_, err := listMCPTools(ctx, entries, first.NextCursor, mcpMaxResultBytes)
		require.ErrorContains(t, err, "Invalid MCP catalog cursor")
		fresh, err := listMCPTools(ctx, entries, "", mcpMaxResultBytes)
		require.NoError(t, err)
		require.Len(t, fresh.Tools, mcpCatalogPageSize)
		require.Empty(t, fresh.NextCursor)
	})
	t.Run("changed grant scope", func(t *testing.T) {
		newScope := authorization.WithDelegatedPrincipal(t.Context(), principal,
			[]string{authorization.DelegationScopeKey(principal.Source(), "listProjects")},
			func(context.Context, postgres.DBTX) error { return nil })
		_, err := listMCPTools(newScope, entries, first.NextCursor, mcpMaxResultBytes)
		require.ErrorContains(t, err, "Invalid MCP catalog cursor")
		fresh, err := listMCPTools(newScope, entries, "", mcpMaxResultBytes)
		require.NoError(t, err)
		require.Len(t, fresh.Tools, 1)
		require.Equal(t, "list_projects", fresh.Tools[0].Name)
	})
	_, err = listMCPTools(ctx, entries, "forged", mcpMaxResultBytes)
	require.ErrorContains(t, err, "Invalid MCP catalog cursor")
	raw, err := json.Marshal(public)
	require.NoError(t, err)
	require.NotContains(t, string(raw), "distribution_project_")
}

func TestMCPCatalogPaginatesDataSourceDefinitions(t *testing.T) {
	s := &server{}
	tools, err := s.coreMCPTools()
	require.NoError(t, err)
	var reads []MCPToolRegistration
	for _, tool := range tools {
		if tool.PolicyOperation == "getDataSource" || tool.PolicyOperation == "listDataSources" || tool.PolicyOperation == "introspectDataSourceSchema" ||
			tool.PolicyOperation == "getCachedDataSourceSchemaPage" {
			tool.Available = nil
			reads = append(reads, tool)
		}
	}
	entries, err := compileMCPCatalog(reads)
	require.NoError(t, err)
	require.Len(t, entries, 4)
	principal := authorization.DelegatedPrincipal{Organization: "first", User: "member", PrincipalID: "member:1"}
	ctx := authorization.WithDelegatedPrincipal(t.Context(), principal,
		[]string{
			authorization.DelegationScopeKey(principal.Source(), "getDataSource"),
			authorization.DelegationScopeKey(principal.Source(), "listDataSources"),
			authorization.DelegationScopeKey(principal.Source(), "introspectDataSourceSchema"),
			authorization.DelegationScopeKey(principal.Source(), "getCachedDataSourceSchemaPage"),
		}, func(context.Context, postgres.DBTX) error { return nil })
	first, err := listMCPTools(ctx, entries, "", entries[0].encodedSize)
	require.NoError(t, err)
	require.Len(t, first.Tools, 1)
	require.Equal(t, "get_cached_data_source_schema", first.Tools[0].Name)
	require.NotEmpty(t, first.NextCursor)
	rest, err := listMCPTools(ctx, entries, first.NextCursor, mcpMaxResultBytes)
	require.NoError(t, err)
	require.Len(t, rest.Tools, 3)
	require.Equal(t, "get_cached_data_source_schema_page", rest.Tools[0].Name)
	require.Equal(t, "get_data_source", rest.Tools[1].Name)
	require.Equal(t, "list_data_sources", rest.Tools[2].Name)
	require.Empty(t, rest.NextCursor)
}

func TestMCPConnectorCatalogFollowsInstallation(t *testing.T) {
	registry, err := connector.NewRegistry([]string{"postgres"}, map[model.DataSourceType][]connector.ConnectionMethod{
		model.DataSourceTypePostgres: {
			{ID: "password", Name: "Password", Availability: connector.Availability{Code: connector.Available}},
			{ID: "fixture_unavailable", Name: "Unconfigured", Availability: connector.Availability{Code: connector.MissingSetup}},
		},
	})
	require.NoError(t, err)
	policy, err := authorization.New(nil, func(context.Context, slug.Slug, slug.Slug, slug.Slug, model.AuthorizationTarget) (model.AuthorizationFacts, error) {
		return model.AuthorizationFacts{
			Valid: true, PrincipalID: "member:1", OrganizationID: "1",
			Bindings: []model.AuthorizationBinding{{Scope: "organization", ScopeID: "1", Permissions: []string{"datasources:read"}}},
		}, nil
	})
	require.NoError(t, err)
	s := &server{authorizationService: policy, connectorRegistry: registry}
	tools, err := s.coreMCPTools()
	require.NoError(t, err)
	entries, err := compileMCPCatalog(tools)
	require.NoError(t, err)
	principal := authorization.DelegatedPrincipal{Organization: "first", User: "member", PrincipalID: "member:1"}
	ctx := authorization.WithDelegatedPrincipal(t.Context(), principal, []string{authorization.DelegationScopeKey(principal.Source(), "listConnectorDescriptors")},
		func(context.Context, postgres.DBTX) error { return nil })
	ctx = context.WithValue(ctx, mcpPrincipalKey{}, principal)
	listed, err := listMCPTools(ctx, entries, "", mcpMaxResultBytes)
	require.NoError(t, err)
	require.Len(t, listed.Tools, 1)
	require.Equal(t, "list_connector_descriptors", listed.Tools[0].Name)
	i := slices.IndexFunc(entries, func(entry mcpCatalogEntry) bool { return entry.Name == listed.Tools[0].Name })
	require.GreaterOrEqual(t, i, 0)
	req := &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{}}
	result := s.callMCPTool(ctx, entries[i], req)
	require.False(t, result.IsError)
	raw, err := json.Marshal(result.StructuredContent)
	require.NoError(t, err)
	require.Contains(t, string(raw), "fixture_unavailable")
	require.Contains(t, string(raw), "missing_operator_setup")
	require.Contains(t, string(raw), "operator_disabled")
	var response connectorDescriptorsResponse
	require.NoError(t, json.Unmarshal(raw, &response))
	stripeIndex := slices.IndexFunc(response.Connectors, func(descriptor api.ConnectorDescriptor) bool {
		return descriptor.Id == "stripe"
	})
	require.GreaterOrEqual(t, stripeIndex, 0)
	maturity := response.Connectors[stripeIndex].Maturity
	require.NotNil(t, maturity)
	require.NotNil(t, maturity.Level)
	require.Equal(t, "Preview", string(*maturity.Level))
	require.Equal(t, []string{"test", "live"}, maturity.ProviderModes)
	require.Equal(t, []string{"OAuth", "Restricted API key"}, maturity.CredentialModes)
	require.Contains(t, maturity.SourcePagination, "one page")
	require.Len(t, maturity.SourceWorkflows, 1)
	require.Equal(t, "invoices", maturity.SourceWorkflows[0].ObjectType)
	s.connectorRegistry = nil
	require.Contains(t, s.callMCPTool(ctx, entries[i], req).Content[0].(*mcp.TextContent).Text, "MCP_CAPABILITY_UNAVAILABLE")
}

func TestMCPSnowflakeOnboardingFollowsInstallation(t *testing.T) {
	registry, err := connector.NewRegistry([]string{"snowflake"}, nil)
	require.NoError(t, err)
	s := &server{datasourcesService: &fakeDataSourcesService{}, connectorRegistry: registry}
	tools, err := s.coreMCPTools()
	require.NoError(t, err)
	entries, err := compileMCPCatalog(tools)
	require.NoError(t, err)
	index := slices.IndexFunc(entries, func(entry mcpCatalogEntry) bool { return entry.Name == "get_snowflake_onboarding" })
	require.GreaterOrEqual(t, index, 0)
	require.False(t, entries[index].available())
	s.WithSnowflakeWorkloadIdentity(true)
	require.True(t, entries[index].available())
	s.connectorRegistry, err = connector.NewRegistry([]string{"postgres"}, nil)
	require.NoError(t, err)
	require.False(t, entries[index].available())
}

func TestMCPRecencyWriteAvailabilityRequiresAdmission(t *testing.T) {
	s := &server{pipelinesService: &fakePipelinesService{}, runRecencyService: fakeRunRecencyService{}}
	tools, err := s.coreMCPTools()
	require.NoError(t, err)
	i := slices.IndexFunc(tools, func(tool MCPToolRegistration) bool { return tool.Name == "update_successful_run_recency" })
	require.NotEqual(t, -1, i)
	require.False(t, tools[i].Available())

	s.admissionService = &testfakes.AdmissionService{}
	require.True(t, tools[i].Available())
}

func TestMCPStructuredResultFitsWireBudget(t *testing.T) {
	id, err := jsonrpc.MakeID("fixture")
	require.NoError(t, err)
	fit, err := json.Marshal(strings.Repeat(`"`, 100))
	require.NoError(t, err)
	result := mcpStructuredResult(fit, id, mcpMaxResultBytes)
	require.Equal(t, string(fit), result.Content[0].(*mcp.TextContent).Text)
	large, err := json.Marshal(strings.Repeat(`"`, 46000))
	require.NoError(t, err)
	require.LessOrEqual(t, len(large), mcpMaxToolResultBytes)
	result = mcpStructuredResult(large, id, mcpMaxResultBytes)
	require.Equal(t, "See structuredContent for the complete result.", result.Content[0].(*mcp.TextContent).Text)
	structured, ok := result.StructuredContent.(json.RawMessage)
	require.True(t, ok)
	require.JSONEq(t, string(large), string(structured))
	encoded, err := json.Marshal(result)
	require.NoError(t, err)
	require.Less(t, len(encoded), mcpMaxResultBytes)
}

func TestMCPOrganizationDeletionErrors(t *testing.T) {
	for _, err := range []*xerror.Error{orgsvc.ErrDeletionBlocked, orgsvc.ErrDeletionConflict} {
		result := safeMCPToolError(err)
		require.True(t, result.IsError)
		var response struct {
			Code string `json:"code"`
		}
		require.NoError(t, json.Unmarshal([]byte(result.Content[0].(*mcp.TextContent).Text), &response))
		require.Equal(t, err.Code(), response.Code)
	}
}
