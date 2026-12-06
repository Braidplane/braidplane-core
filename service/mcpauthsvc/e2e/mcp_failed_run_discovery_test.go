package e2e

import (
	"encoding/json"
	"net/http"
	"net/url"
	"slices"
	"strconv"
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

type mcpRunDiscoveryTransport struct {
	app   *fiber.App
	token string
}

func (fixture mcpRunDiscoveryTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	request := req.Clone(req.Context())
	request.Header.Set("Authorization", "Bearer "+fixture.token)
	request.Header.Set("X-Forwarded-Host", "api.example.test")
	request.Header.Set("X-Forwarded-Proto", "https")
	return fixture.app.Test(request, fiber.TestConfig{Timeout: 5 * time.Second, FailOnTimeout: true})
}

func checkMCPFailedRunDiscovery(t *testing.T, server *transport.Server, tokens *mcpauthsvc.TokenService, user, machine, runList string, rest func(*testing.T, string, string, string, string, int) string) {
	t.Helper()
	app := fiber.New(fiber.Config{ErrorHandler: apierror.Middleware(), TrustProxy: true, TrustProxyConfig: fiber.TrustProxyConfig{Proxies: []string{"0.0.0.0"}}})
	require.NoError(t, server.RegisterMCPEndpoint(app, "api.example.test", tokens, httpsecurity.NewMemoryAbuseLimiter(), 100, time.Minute, nil))
	for _, fixture := range []struct{ protocol, token string }{{"2026-07-28", user}, {"2025-11-25", machine}} {
		t.Run(fixture.protocol, func(t *testing.T) {
			client := mcp.NewClient(&mcp.Implementation{Name: "run-discovery-fixture", Version: "1"}, nil)
			session, err := client.Connect(t.Context(), &mcp.StreamableClientTransport{
				Endpoint:   "http://backend.test/api/mcp",
				HTTPClient: &http.Client{Transport: mcpRunDiscoveryTransport{app: app, token: fixture.token}},
			}, &mcp.ClientSessionOptions{ProtocolVersion: fixture.protocol})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, session.Close()) })
			require.Equal(t, fixture.protocol, session.InitializeResult().ProtocolVersion)
			instructions := session.InitializeResult().Instructions
			guide, _, _ := strings.Cut(instructions, "\n")
			names, found := strings.CutPrefix(guide, "Why did last night's run fail? Use ")
			require.True(t, found, "%s", instructions)
			workflow := strings.Split(strings.TrimSuffix(names, "."), " then ")
			require.Equal(t, []string{"list_pipeline_runs", "read_run_progress"}, workflow)
			require.Contains(t, instructions, "next_after_event as query.after_event")

			call := func(tool int, path, query map[string]any) *mcp.CallToolResult {
				t.Helper()
				result, err := session.CallTool(t.Context(), &mcp.CallToolParams{
					Name: workflow[tool], Arguments: map[string]any{"path": path, "query": query},
				})
				require.NoError(t, err)
				return result
			}
			structured := func(result *mcp.CallToolResult, restPath string) []byte {
				t.Helper()
				if result.IsError {
					failure, err := json.Marshal(result.Content)
					require.NoError(t, err)
					t.Fatalf("MCP call for %s failed: %s", restPath, failure)
				}
				payload, err := json.Marshal(result.StructuredContent)
				require.NoError(t, err)
				var expected, actual map[string]any
				require.NoError(t, json.Unmarshal([]byte(rest(t, http.MethodGet, restPath, fixture.token, "", http.StatusOK)), &expected))
				require.NoError(t, json.Unmarshal(payload, &actual))
				// The progress handler samples the clock independently for each request.
				if _, present := expected["server_time"]; present {
					require.NotEmpty(t, actual["server_time"])
					delete(expected, "server_time")
					delete(actual, "server_time")
				}
				require.Equal(t, expected, actual)
				return payload
			}
			path := map[string]any{"project_slug": "visible", "environment_slug": "catalog-qa"}
			query := map[string]any{"status": "failed", "limit": 1}
			restQuery := "?status=failed&limit=1"
			after := time.Date(2026, 1, 1, 18, 0, 0, 0, time.UTC)
			before := after.Add(12 * time.Hour)
			var matches []string
			for page := range 2 {
				payload := structured(call(0, path, query), runList+restQuery)
				var listed api.PipelineRunListResponse
				require.NoError(t, json.Unmarshal(payload, &listed))
				require.Len(t, listed.Runs, 1)
				run := listed.Runs[0]
				if !run.StartedAt.Before(after) && run.StartedAt.Before(before) {
					matches = append(matches, run.RunSlug)
				}
				if page == 0 {
					require.True(t, listed.HasMore)
					require.NotNil(t, listed.NextCursor)
					query["cursor"] = *listed.NextCursor
					restQuery += "&cursor=" + url.QueryEscape(*listed.NextCursor)
				} else {
					require.False(t, listed.HasMore)
				}
			}
			require.Equal(t, []string{"retained"}, matches)
			path["run_slug"] = matches[0]
			progressPath := runList + "/" + matches[0] + "/progress?limit=1"
			firstPage := structured(call(1, path, map[string]any{"limit": 1}), progressPath)
			var initial api.PipelineRunProgress
			require.NoError(t, json.Unmarshal(firstPage, &initial))
			require.True(t, initial.HasMore)
			require.Len(t, initial.Events, 1)
			require.Equal(t, "step_started", initial.Events[0].Type)
			progressJSON := structured(call(1, path, map[string]any{"limit": 1, "after_event": initial.NextAfterEvent}),
				progressPath+"&after_event="+strconv.FormatInt(initial.NextAfterEvent, 10))
			var progress api.PipelineRunProgress
			require.NoError(t, json.Unmarshal(progressJSON, &progress))
			require.Equal(t, matches[0], progress.Metadata.RunSlug)
			require.Equal(t, api.PipelineRunReplaySafetyStatusBlocked, progress.Metadata.Incremental.ReplaySafetyStatus)
			require.Equal(t, 1, progress.FailedSteps)
			require.False(t, progress.HasMore)
			require.Len(t, progress.Events, 1)
			require.Equal(t, "step_failed", progress.Events[0].Type)
			require.NotNil(t, progress.Events[0].Step)
			require.Equal(t, "read-orders", *progress.Events[0].Step)
			require.NotNil(t, progress.Metadata.FailureKind)
			require.Equal(t, api.PipelineRunFailureKindDataSource, *progress.Metadata.FailureKind)
			require.NotContains(t, string(progressJSON), "synthetic-timeline-diagnostic")
			require.NotContains(t, string(progressJSON), "synthetic-provider-diagnostic")
			path["environment_slug"] = "catalog-staging"
			denied := call(1, path, map[string]any{"limit": 1})
			require.True(t, denied.IsError)
			require.Contains(t, denied.Content[0].(*mcp.TextContent).Text, "AUTH_FORBIDDEN")
			t.Logf("Failure evidence: visible/catalog-qa/%s, %s, %s", matches[0], *progress.Events[0].Step, *progress.Metadata.FailureKind)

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
			t.Logf("Workflow instructions: %d bytes. Full catalog: %d of %d definitions unrelated (%d JSON bytes).", len(instructions), irrelevantTools, len(catalog), irrelevantBytes)
		})
	}
}
