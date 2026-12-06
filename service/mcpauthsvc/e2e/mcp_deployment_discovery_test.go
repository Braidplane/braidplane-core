package e2e

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gofiber/fiber/v3"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
	"github.com/Braidplane/braidplane-core/service/mcpauthsvc"
	transport "github.com/Braidplane/braidplane-core/transport/http"
)

type mcpDiscoveryTransport struct {
	app   *fiber.App
	token string
}

func (fixture mcpDiscoveryTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	request := req.Clone(req.Context())
	request.Header.Set("Authorization", "Bearer "+fixture.token)
	request.Header.Set("X-Forwarded-Host", "api.example.test")
	request.Header.Set("X-Forwarded-Proto", "https")
	return fixture.app.Test(request, fiber.TestConfig{Timeout: 5 * time.Second, FailOnTimeout: true})
}

func newMCPDiscoveryApp(t *testing.T, server *transport.Server, tokens *mcpauthsvc.TokenService) *fiber.App {
	t.Helper()
	app := fiber.New(fiber.Config{ErrorHandler: apierror.Middleware(), TrustProxy: true, TrustProxyConfig: fiber.TrustProxyConfig{Proxies: []string{"0.0.0.0"}}})
	require.NoError(t, server.RegisterMCPEndpoint(app, "api.example.test", tokens, httpsecurity.NewMemoryAbuseLimiter(), 100, time.Minute, nil))
	return app
}

func openMCPDiscoverySession(t *testing.T, app *fiber.App, protocol, token string) *mcp.ClientSession {
	t.Helper()
	client := mcp.NewClient(&mcp.Implementation{Name: "workflow-discovery-fixture", Version: "1"}, nil)
	session, err := client.Connect(t.Context(), &mcp.StreamableClientTransport{
		Endpoint:   "http://backend.test/api/mcp",
		HTTPClient: &http.Client{Transport: mcpDiscoveryTransport{app: app, token: token}},
	}, &mcp.ClientSessionOptions{ProtocolVersion: protocol})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, session.Close()) })
	require.Equal(t, protocol, session.InitializeResult().ProtocolVersion)
	return session
}

func discoveredMCPWorkflow(t *testing.T, session *mcp.ClientSession, question string) []string {
	t.Helper()
	instructions := session.InitializeResult().Instructions
	for line := range strings.SplitSeq(instructions, "\n") {
		if tools, found := strings.CutPrefix(line, question+" Use "); found {
			return strings.Split(strings.TrimSuffix(tools, "."), " then ")
		}
	}
	t.Fatalf("no workflow matches %q in %s", question, instructions)
	return nil
}

func logMCPWorkflowContext(t *testing.T, session *mcp.ClientSession, workflow []string) {
	t.Helper()
	irrelevantTools, irrelevantBytes := 0, 0
	var catalog []string
	for tool, err := range session.Tools(t.Context(), nil) {
		require.NoError(t, err)
		catalog = append(catalog, tool.Name)
		if !slices.Contains(workflow, tool.Name) {
			definition, err := json.Marshal(tool)
			require.NoError(t, err)
			irrelevantTools++
			irrelevantBytes += len(definition)
		}
	}
	require.Subset(t, catalog, workflow)
	t.Logf("Workflow instructions: %d bytes. Full catalog: %d of %d definitions unrelated (%d JSON bytes).",
		len(session.InitializeResult().Instructions), irrelevantTools, len(catalog), irrelevantBytes)
}

func checkMCPDeploymentDiscovery(t *testing.T, server *transport.Server, tokens *mcpauthsvc.TokenService, user, machine string, candidate json.RawMessage, savedHash string, firstDeployment bool, rest func(*testing.T, string, string, string, string, int) string) {
	t.Helper()
	app := newMCPDiscoveryApp(t, server, tokens)
	for _, fixture := range []struct{ protocol, token string }{{"2026-07-28", user}, {"2025-11-25", machine}} {
		t.Run(fixture.protocol, func(t *testing.T) {
			session := openMCPDiscoverySession(t, app, fixture.protocol, fixture.token)
			workflow := discoveredMCPWorkflow(t, session, "What changes if I deploy this candidate?")
			require.Equal(t, []string{"compare_deployment_candidate", "preview_deployment_targets"}, workflow)
			const target = "/organizations/first/projects/visible/environments/catalog-qa/pipelines/catalog"
			path := map[string]string{"project_slug": "visible", "environment_slug": "catalog-qa", "pipeline_slug": "catalog"}
			call := func(tool int, body json.RawMessage) *mcp.CallToolResult {
				t.Helper()
				result, err := session.CallTool(t.Context(), &mcp.CallToolParams{
					Name: workflow[tool], Arguments: map[string]any{"path": path, "body": body},
				})
				require.NoError(t, err)
				return result
			}
			structured := func(result *mcp.CallToolResult, suffix string, body json.RawMessage) []byte {
				t.Helper()
				if result.IsError {
					failure, err := json.Marshal(result.Content)
					require.NoError(t, err)
					t.Fatalf("MCP call for %s failed: %s", suffix, failure)
				}
				payload, err := json.Marshal(result.StructuredContent)
				require.NoError(t, err)
				require.JSONEq(t, rest(t, http.MethodPost, target+suffix, fixture.token, string(body), http.StatusOK), string(payload))
				return payload
			}
			const comparePath = "/deployment:compare"
			const previewPath = "/deployment:preview"
			toolError := func(result *mcp.CallToolResult, code string) {
				t.Helper()
				require.True(t, result.IsError)
				require.Contains(t, result.Content[0].(*mcp.TextContent).Text, code)
			}
			if firstDeployment {
				require.Contains(t, session.InitializeResult().Instructions, "use the known saved hash if comparison is unavailable")
				toolError(call(0, candidate), "AUTH_FORBIDDEN")
				rest(t, http.MethodPost, target+comparePath, fixture.token, string(candidate), http.StatusForbidden)
				previewArgs, err := json.Marshal(api.PipelineDeploymentPreviewRequest{SpecHash: savedHash})
				require.NoError(t, err)
				var preview api.PipelineDeploymentPreview
				require.NoError(t, json.Unmarshal(structured(call(1, previewArgs), previewPath, previewArgs), &preview))
				require.Equal(t, api.PipelineDeploymentPreviewCurrentTargetsStatusNoDeployment, preview.CurrentTargetsStatus)
				require.Zero(t, preview.DeploymentRevision)
				require.Equal(t, savedHash, preview.CandidateSpecHash)
				require.NotEmpty(t, preview.PreviewDigest)
				require.NotEmpty(t, preview.TargetChanges)
				logMCPWorkflowContext(t, session, workflow)
				return
			}
			var comparison api.PipelineDeploymentComparison
			require.NoError(t, json.Unmarshal(structured(call(0, candidate), comparePath, candidate), &comparison))
			require.Equal(t, "visible", comparison.ProjectSlug)
			require.Equal(t, "catalog-qa", comparison.EnvironmentSlug)
			require.EqualValues(t, 2, comparison.DeploymentRevision)
			require.Equal(t, strings.Repeat("a", 64), comparison.BaselineSpecHash)
			require.Equal(t, savedHash, comparison.CandidateSpecHash)
			require.NotEmpty(t, comparison.Findings)

			previewArgs, err := json.Marshal(api.PipelineDeploymentPreviewRequest{SpecHash: comparison.CandidateSpecHash})
			require.NoError(t, err)
			var preview api.PipelineDeploymentPreview
			require.NoError(t, json.Unmarshal(structured(call(1, previewArgs), previewPath, previewArgs), &preview))
			require.Equal(t, comparison.DeploymentRevision, preview.DeploymentRevision)
			require.Equal(t, comparison.CandidateSpecHash, preview.CandidateSpecHash)
			require.NotEmpty(t, preview.PreviewDigest)
			require.Len(t, preview.CandidateTargets, 1)
			require.Equal(t, "binding-base", preview.CandidateTargets[0].DataSourceSlug)

			draft := json.RawMessage(strings.Replace(string(candidate), "Synthetic compilation", "Unsaved fixture candidate", 1))
			var unsaved api.PipelineDeploymentComparison
			require.NoError(t, json.Unmarshal(structured(call(0, draft), comparePath, draft), &unsaved))
			require.NotEqual(t, savedHash, unsaved.CandidateSpecHash)
			require.Equal(t, comparison.DeploymentRevision, unsaved.DeploymentRevision)
			unsavedPreview, err := json.Marshal(api.PipelineDeploymentPreviewRequest{SpecHash: unsaved.CandidateSpecHash})
			require.NoError(t, err)
			toolError(call(1, unsavedPreview), "NOT_FOUND")
			rest(t, http.MethodPost, target+previewPath, fixture.token, string(unsavedPreview), http.StatusNotFound)
			path["environment_slug"] = "catalog-staging"
			for tool, body := range []json.RawMessage{candidate, previewArgs} {
				toolError(call(tool, body), "AUTH_FORBIDDEN")
			}
			t.Logf("Deployment evidence: visible/catalog-qa revision %d, baseline %s, candidate %s, %d findings, preview %s",
				comparison.DeploymentRevision, comparison.BaselineSpecHash, comparison.CandidateSpecHash, len(comparison.Findings), preview.PreviewDigest)
			logMCPWorkflowContext(t, session, workflow)
		})
	}
}
