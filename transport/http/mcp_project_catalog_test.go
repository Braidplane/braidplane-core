package http

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/projectssvc"
)

type mcpProjectCatalogRecorder struct {
	projectssvc.Service
	org    slug.Slug
	limits []int
	err    error
}

func (p *mcpProjectCatalogRecorder) ListProjects(_ context.Context, org slug.Slug, req model.ListRequest) (model.ListResponse[model.Project], error) {
	p.org = org
	p.limits = append(p.limits, req.Limit)
	return model.ListResponse[model.Project]{}, p.err
}

func TestMCPToolBoundaryProjectCatalog(t *testing.T) {
	projects := &mcpProjectCatalogRecorder{}
	s := &server{projectsService: projects, orgService: &fakeOrgService{}}
	tools, err := s.coreMCPTools()
	require.NoError(t, err)
	var selected []MCPToolRegistration
	for _, tool := range tools {
		if tool.PolicyOperation == "listProjects" || tool.PolicyOperation == "getOrganization" {
			selected = append(selected, tool)
		}
	}
	require.Len(t, selected, 2)
	entries, err := compileMCPCatalog(selected)
	require.NoError(t, err)
	principal := authorization.DelegatedPrincipal{Organization: "acme", User: "member", PrincipalID: "member:1"}
	ctx := authorization.WithDelegatedPrincipal(t.Context(), principal, []string{authorization.DelegationScopeKey(principal.Source(), "listProjects")}, func(context.Context, postgres.DBTX) error { return nil })
	ctx = context.WithValue(ctx, mcpPrincipalKey{}, principal)
	list, err := listMCPTools(ctx, entries, "", mcpMaxResultBytes)
	require.NoError(t, err)
	require.Len(t, list.Tools, 1)
	require.Equal(t, "list_projects", list.Tools[0].Name)
	require.Equal(t, "private", list.CacheScope)
	_, err = listMCPTools(ctx, entries, strings.Repeat("x", 97), mcpMaxResultBytes)
	require.ErrorContains(t, err, "Invalid MCP catalog cursor")
	_, err = listMCPTools(ctx, entries, "", 1)
	require.ErrorContains(t, err, "size limit")

	if entries[0].Name != "list_projects" {
		entries[0], entries[1] = entries[1], entries[0]
	}
	req := &mcp.CallToolRequest{Params: &mcp.CallToolParamsRaw{Arguments: json.RawMessage(`{"query":{"limit":3}}`)}}
	checkError := func(entry mcpCatalogEntry, code string) {
		t.Helper()
		result := s.callMCPTool(ctx, entry, req)
		require.True(t, result.IsError)
		require.Nil(t, result.StructuredContent)
		require.Len(t, result.Content, 1)
		body := result.Content[0].(*mcp.TextContent).Text
		require.NotContains(t, body, "private diagnostic")
		var failure struct{ Code string }
		require.NoError(t, json.Unmarshal([]byte(body), &failure))
		require.Equal(t, code, failure.Code)
	}
	checkError(entries[1], apierror.CodeAuthForbidden)
	checkError(entries[0], apierror.CodeInternalServerError)
	s.authorizationService, err = authorization.New(nil, func(_ context.Context, org, user, key slug.Slug, _ model.AuthorizationTarget) (model.AuthorizationFacts, error) {
		return model.AuthorizationFacts{
			Valid: org == "acme" && user == "member" && key == "", OrganizationID: "1", PrincipalID: "member:1",
			Bindings: []model.AuthorizationBinding{{Scope: "organization", ScopeID: "1", Permissions: []string{"projects:read"}}},
		}, nil
	})
	require.NoError(t, err)
	req.Params.RequestState = "unexpected"
	checkError(entries[0], apierror.CodeValidationFailed)
	req.Params.RequestState = ""
	require.Empty(t, projects.limits)
	result := s.callMCPTool(ctx, entries[0], req)
	require.False(t, result.IsError, "%v", result.Content)
	require.NotNil(t, result.StructuredContent)
	require.Equal(t, slug.Slug("acme"), projects.org)
	projects.err = xerror.Unexpected().Detail("private diagnostic")
	checkError(entries[0], apierror.CodeInternalServerError)
	require.Equal(t, []int{3, 3}, projects.limits)
}

func TestMCPToolBoundaryCatalogSchemaErrors(t *testing.T) {
	tools, err := (&server{}).coreMCPTools()
	require.NoError(t, err)
	require.NotEmpty(t, tools)
	for _, tc := range []struct{ name, input, output, want string }{
		{"malformed", "{", "", "input"},
		{"wrong dialect", "", "{\"type\":\"object\"}", "output"},
		{"invalid property", `{"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","properties":{"field":{"type":"unknown"}}}`, "", "compile MCP JSON Schema"},
		{"oversized", "", "", "definition"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tool := tools[0]
			if tc.input != "" {
				tool.InputSchema = json.RawMessage(tc.input)
			}
			if tc.output != "" {
				tool.OutputSchema = json.RawMessage(tc.output)
			}
			if tc.name == "oversized" {
				tool.Description = strings.Repeat("x", mcpMaxToolDefinitionBytes)
			}
			entries, err := compileMCPCatalog([]MCPToolRegistration{tool})
			require.ErrorContains(t, err, tc.want)
			require.Nil(t, entries)
		})
	}
}
