package http

import (
	"context"
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gofiber/fiber/v3"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/httpsecurity"
	pipelinediff "github.com/Braidplane/braidplane-core/pkg/pipeline/diff"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
)

type mcpTestTransport func(*http.Request) (*http.Response, error)

func (f mcpTestTransport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

type mcpDiscoveryPipelineService struct {
	pipelinesvc.Service
	t *testing.T
}

func (s mcpDiscoveryPipelineService) run() *pipelinesvc.PipelineRunMetadata {
	at := time.Date(2026, 12, 1, 23, 30, 0, 0, time.UTC)
	reason, secretDetail := "data_source", "synthetic-private-diagnostic"
	return &pipelinesvc.PipelineRunMetadata{
		PipelineSlug: "settlement", EnvironmentSlug: "production", RunSlug: "nightly-failure",
		PipelineVersionSpecHash: "retained-spec", Status: "failed", StepSlug: "fetch-payments", ErrorSummary: &secretDetail,
		FailureKind: &reason, StartedAt: at, EndedAt: &at, CreatedAt: at,
		Source: pipelinerun.RunSourceSummary{
			Type: model.PipelineRunSourceTypeManual, Entrypoint: model.PipelineRunSourceEntrypointUI,
			ActorType: model.EventActorTypeUser, Summary: "synthetic-private-source",
			AttemptNumber: 1, RootRunSlug: "nightly-failure",
		},
		Incremental: pipelinerun.IncrementalRunSummary{Mode: "full", CheckpointStatus: "not_applicable", ReplaySafetyStatus: "blocked"},
	}
}

func (s mcpDiscoveryPipelineService) ListRuns(_ context.Context, org, project, env slug.Slug, filter *pipelinesvc.RunFilters, _ model.ListRequest) (model.ListResponse[*pipelinesvc.PipelineRunMetadata], error) {
	assert.Equal(s.t, []slug.Slug{"first", "finance", "production"}, []slug.Slug{org, project, env})
	if assert.NotNil(s.t, filter) && assert.NotNil(s.t, filter.Status) {
		assert.Equal(s.t, "failed", *filter.Status)
	}
	return model.ListResponse[*pipelinesvc.PipelineRunMetadata]{Items: []*pipelinesvc.PipelineRunMetadata{s.run()}}, nil
}

func (s mcpDiscoveryPipelineService) GetRunProgress(_ context.Context, org, project, env slug.Slug, run string, after int64, limit int) (*pipelinesvc.RunProgress, error) {
	assert.Equal(s.t, []slug.Slug{"first", "finance", "production"}, []slug.Slug{org, project, env})
	assert.Equal(s.t, "nightly-failure", run)
	assert.Zero(s.t, after)
	assert.Equal(s.t, 1, limit)
	metadata := s.run()
	return &pipelinesvc.RunProgress{
		Metadata: *metadata, Revision: 6, FailedSteps: 1, ServerTime: metadata.StartedAt,
		WorkerLiveness: pipelinerun.WorkerLivenessTerminal,
		Events:         []pipelinerun.TimelineEvent{},
	}, nil
}

func (s mcpDiscoveryPipelineService) CompareDeployment(_ context.Context, org, project, env, pipeline slug.Slug, body json.RawMessage) (*pipelinesvc.PipelineDeploymentComparison, error) {
	assert.Equal(s.t, []slug.Slug{"first", "finance", "production", "settlement"}, []slug.Slug{org, project, env, pipeline})
	assert.Contains(s.t, string(body), "fetch-payments")
	return &pipelinesvc.PipelineDeploymentComparison{
		DeploymentRevision: 17, DeployedAt: s.run().StartedAt, BaselineSpecHash: "baseline-17", CandidateSpecHash: "candidate-fixture",
		Impact: &pipelinediff.CheckResult{Severity: pipelinediff.SeverityWarning, Findings: []pipelinediff.Finding{
			{Severity: pipelinediff.SeverityWarning, Message: "Changes the saved query reference"},
		}},
	}, nil
}

func (s mcpDiscoveryPipelineService) PreviewDeployment(ctx context.Context, org, project, env, pipeline slug.Slug, req pipelinesvc.DeployPipelineRequest) (*pipelinesvc.PipelineDeploymentPreview, error) {
	assert.Equal(s.t, []slug.Slug{"first", "finance", "production", "settlement"}, []slug.Slug{org, project, env, pipeline})
	assert.Equal(s.t, "candidate-fixture", req.SpecHash)
	if assert.NotNil(s.t, req.PreviewAccess) {
		assert.NoError(s.t, req.PreviewAccess(ctx, "payments", "", false))
		assert.Error(s.t, req.PreviewAccess(ctx, "unrelated", "", false))
	}
	return &pipelinesvc.PipelineDeploymentPreview{
		CandidateSpecHash: req.SpecHash, CurrentSpecHash: "baseline-17", DeploymentRevision: 17,
		Digest: "preview-fixture-digest", CurrentTargetsStatus: "pinned",
	}, nil
}

func TestMCPIntegerPreservesWholeNumbers(t *testing.T) {
	for text, want := range map[string]mcpInteger{
		"1": 1, "1.0": 1, "1e2": 100, "0e999999999": 0, "-2.0": -2, "9223372036854775807.0": 9223372036854775807,
	} {
		var got mcpInteger
		require.NoError(t, json.Unmarshal([]byte(text), &got), text)
		require.Equal(t, want, got, text)
	}
	for _, text := range []string{"1.5", "9223372036854775808", "1e999999999", `"1"`} {
		var got mcpInteger
		require.Error(t, json.Unmarshal([]byte(text), &got), text)
	}
}

func TestMCPPaginationAndPreviewInputs(t *testing.T) {
	s := &server{}
	for _, number := range []string{"1e0", "1.0"} {
		projects, err := s.prepareMCPListProjects(json.RawMessage(`{"query":{"limit":` + number + `}}`))
		require.NoError(t, err)
		require.NotNil(t, projects.Execute)
		runs, err := s.prepareMCPListPipelineRuns(json.RawMessage(`{"path":{"project_slug":"fixture","environment_slug":"fixture"},"query":{"limit":` + number + `}}`))
		require.NoError(t, err)
		require.NotNil(t, runs.Execute)
	}
	_, err := s.prepareMCPListProjects(json.RawMessage(`{"query":{"limit":2147483648}}`))
	require.Error(t, err)

	contracts, err := PublicMCPToolContracts()
	require.NoError(t, err)
	for _, tool := range contracts {
		if tool.Name == "preview_deployment_targets" {
			schema, err := compileMCPObject(tool.Contract.InputSchema)
			require.NoError(t, err)
			path := `{"path":{"project_slug":"fixture","environment_slug":"fixture","pipeline_slug":"fixture"},"body":`
			require.True(t, validMCPValue(schema, json.RawMessage(path+`{"spec_hash":"fixture"}}`)))
			digest := "sha256:" + strings.Repeat("0", 64)
			require.True(t, validMCPValue(schema, json.RawMessage(path+`{"spec_hash":"fixture","resolution_digest":"`+digest+`"}}`)))
			require.False(t, validMCPValue(schema, json.RawMessage(path+`{"spec_hash":"fixture","resolution_digest":"latest"}}`)))
			require.False(t, validMCPValue(schema, json.RawMessage(path+`{"spec_hash":"fixture","resolution_digest":"`+digest+`","compiled_plan_digest":"`+digest+`"}}`)))
			return
		}
	}
	t.Fatal("missing MCP deployment preview contract")
}

func TestMCPFailedRunGuideRequiresBothToolsInScope(t *testing.T) {
	principal := authorization.DelegatedPrincipal{Organization: "first", User: "member"}
	scope := func(operations ...string) context.Context {
		t.Helper()
		var keys []string
		for _, operation := range operations {
			keys = append(keys, authorization.DelegationScopeKey(principal.Source(), operation))
		}
		return authorization.WithDelegatedPrincipal(t.Context(), principal, keys, func(context.Context, postgres.DBTX) error { return nil })
	}
	entries := []mcpCatalogEntry{
		{MCPToolRegistration: MCPToolRegistration{Name: "list_pipeline_runs", PolicyOperation: "listPipelineRuns"}},
		{MCPToolRegistration: MCPToolRegistration{Name: "read_run_progress", PolicyOperation: "getPipelineRunProgress"}},
	}
	complete := scope("listPipelineRuns", "getPipelineRunProgress")
	require.Contains(t, mcpRunFailureInstructions(complete, entries), "Why did last night's run fail?")
	require.Empty(t, mcpRunFailureInstructions(scope("listPipelineRuns"), entries))
	require.Empty(t, mcpRunFailureInstructions(complete, entries[:1]))
	entries[1].Available = func() bool { return false }
	require.Empty(t, mcpRunFailureInstructions(complete, entries))
}

func TestMCPDiscoveryJourneys(t *testing.T) {
	var policyCalls atomic.Int32
	denyAuthored := false
	policy, err := authorization.New(nil, func(_ context.Context, org, user, key slug.Slug, target model.AuthorizationTarget) (model.AuthorizationFacts, error) {
		policyCalls.Add(1)
		selected := target.ProjectSlug == "finance" && (target.EnvironmentSlug == "production" || (target.Kind == "pipelines" && !denyAuthored))
		selectedSource := target.Kind == "datasources" && target.Slug == "payments"
		valid := org == "first" && user == "member" && key == "" && (selected || selectedSource)
		kind := target.Kind
		if kind == "deployed_pipelines" || kind == "deployment_targets" {
			kind = "pipelines"
		}
		facts := model.AuthorizationFacts{
			Valid: valid, PrincipalID: "member:1", OrganizationID: "1",
			ProjectID: "2", EnvironmentID: "3", TargetID: kind + ":4",
			Bindings: []model.AuthorizationBinding{{Scope: "organization", ScopeID: "1", Permissions: []string{"pipelines:read", "datasources:read"}}},
		}
		return facts, nil
	})
	require.NoError(t, err)
	s := &server{authorizationService: policy, projectsService: &mcpFixtureProjects{t: t}, pipelinesService: mcpDiscoveryPipelineService{t: t}}
	catalog, err := s.newMCPCatalog(nil)
	require.NoError(t, err)
	app := fiber.New()
	app.All(httpsecurity.MCPResourcePath, newMCPEndpoint(mcpEndpointConfig{
		authenticate: func(ctx context.Context, token, _ string) (context.Context, authorization.DelegatedPrincipal, error) {
			principal := authorization.DelegatedPrincipal{Organization: "first", User: "member", PrincipalID: "member:1"}
			keys := authorization.DelegationScopeKeys(principal.Source())
			if token == "comparison-only" {
				keys = []string{authorization.DelegationScopeKey(principal.Source(), "comparePipelineDeployment")}
			}
			ctx = authorization.WithDelegatedPrincipal(ctx, principal, keys,
				func(context.Context, postgres.DBTX) error { return nil })
			return ctx, principal, nil
		},
		limiter: httpsecurity.NewMemoryAbuseLimiter(), requestLimit: 100, requestWindow: time.Minute,
	}, catalog))

	startSession := func(t *testing.T, protocol, token string, relevant ...string) *mcp.ClientSession {
		t.Helper()
		client := mcp.NewClient(&mcp.Implementation{Name: "mcp-fixture-client", Version: "1"}, nil)
		session, err := client.Connect(t.Context(), &mcp.StreamableClientTransport{
			Endpoint: "http://fixture.example.test/api/mcp",
			HTTPClient: &http.Client{Transport: mcpTestTransport(func(req *http.Request) (*http.Response, error) {
				req.Header.Set("Authorization", "Bearer "+token)
				return app.Test(req)
			})},
		}, &mcp.ClientSessionOptions{ProtocolVersion: protocol})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, session.Close()) })
		require.Equal(t, protocol, session.InitializeResult().ProtocolVersion)
		var names []string
		irrelevantTools, irrelevantBytes := 0, 0
		for tool, err := range session.Tools(t.Context(), nil) {
			require.NoError(t, err)
			require.NotContains(t, names, tool.Name)
			names = append(names, tool.Name)
			require.NotEmpty(t, tool.Description)
			if !slices.Contains(relevant, tool.Name) {
				raw, err := json.Marshal(tool)
				require.NoError(t, err)
				irrelevantTools++
				irrelevantBytes += len(raw)
			}
		}
		require.Subset(t, names, relevant)
		t.Logf("%d of %d tool definitions are unrelated to this fixture (%d JSON bytes)", irrelevantTools, len(names), irrelevantBytes)
		return session
	}

	path := map[string]any{"project_slug": "finance", "environment_slug": "production"}
	call := func(t *testing.T, session *mcp.ClientSession, name string, args any) *mcp.CallToolResult {
		t.Helper()
		result, err := session.CallTool(t.Context(), &mcp.CallToolParams{Name: name, Arguments: args})
		require.NoError(t, err)
		return result
	}
	t.Run("Why did last night's run fail?", func(t *testing.T) {
		fixture := mcpDiscoveryPipelineService{t: t}.run()
		require.NotNil(t, pipelineRunStatus(t.Context(), fixture).Source)
		session := startSession(t, mcpModern, "fixture", "list_pipeline_runs", "read_run_progress")
		result := call(t, session, "list_pipeline_runs", map[string]any{"path": path, "query": map[string]any{"status": "failed"}})
		require.False(t, result.IsError)
		output, err := json.Marshal(result.StructuredContent)
		require.NoError(t, err)
		var listed api.PipelineRunListResponse
		require.NoError(t, json.Unmarshal(output, &listed))
		require.Len(t, listed.Runs, 1)
		require.Equal(t, "nightly-failure", listed.Runs[0].RunSlug)
		require.Nil(t, listed.Runs[0].Source)
		require.NotContains(t, string(output), `"source":`)
		progressPath := map[string]any{"project_slug": "finance", "environment_slug": "production", "run_slug": listed.Runs[0].RunSlug}
		progress := call(t, session, "read_run_progress", map[string]any{
			"path": progressPath, "query": json.RawMessage(`{"after_event":0.0,"limit":1e0}`),
		})
		require.False(t, progress.IsError, "%v", progress.Content)
		raw, err := json.Marshal(progress.StructuredContent)
		require.NoError(t, err)
		require.Contains(t, string(raw), "nightly-failure")
		require.Contains(t, string(raw), "fetch-payments")
		require.Contains(t, string(raw), "data_source")
		require.NotContains(t, string(raw), "synthetic-private")
		require.NotContains(t, string(raw), `"source":`)
		progressPath["environment_slug"] = "denied"
		denied := call(t, session, "read_run_progress", map[string]any{"path": progressPath, "query": map[string]any{"limit": 1}})
		require.True(t, denied.IsError)
		require.Contains(t, denied.Content[0].(*mcp.TextContent).Text, "AUTH_FORBIDDEN")
	})
	t.Run("schema feedback before dispatch", func(t *testing.T) {
		contracts, err := PublicMCPToolContracts()
		require.NoError(t, err)
		var example any
		for _, tool := range contracts {
			if tool.Name == "compare_deployment_candidate" {
				example = tool.Contract.BodyExample
			}
		}
		require.NotNil(t, example)
		for _, protocol := range []string{mcpModern, mcpLegacy} {
			t.Run(protocol, func(t *testing.T) {
				session := startSession(t, protocol, "fixture", "compare_deployment_candidate", "list_projects")
				before := policyCalls.Load()
				rejected := func(tool string, args any, want ...string) {
					t.Helper()
					result := call(t, session, tool, args)
					require.True(t, result.IsError)
					require.Nil(t, result.StructuredContent)
					require.Len(t, result.Content, 1)
					text := result.Content[0].(*mcp.TextContent).Text
					require.NotContains(t, text, "private-canary")
					var failure struct{ Code, Message string }
					require.NoError(t, json.Unmarshal([]byte(text), &failure))
					require.Equal(t, "VALIDATION_FAILED", failure.Code)
					for _, part := range want {
						require.Contains(t, failure.Message, part)
					}
					require.Equal(t, before, policyCalls.Load())
				}
				args := map[string]any{"path": map[string]string{"project_slug": "finance", "environment_slug": "production", "pipeline_slug": "settlement"}}
				for _, key := range []string{"spec", "candidate_spec"} {
					args["body"] = map[string]any{key: "private-canary"}
					rejected("compare_deployment_candidate", args, "body."+key, "body.metadata is required", "body.steps is required")
				}
				for _, test := range []struct {
					query map[string]any
					want  string
				}{
					{map[string]any{"limit": 0}, "query.limit must be at least 1"},
					{map[string]any{"limit": 101}, "query.limit must be at most 100"},
					{map[string]any{"limit": "private-canary"}, "query.limit must be of type integer"},
					{map[string]any{"private-canary": "private-canary"}, "query contains an unknown field"},
				} {
					rejected("list_projects", map[string]any{"query": test.query}, test.want)
				}
				args["body"] = example
				result := call(t, session, "compare_deployment_candidate", args)
				require.False(t, result.IsError, "%v", result.Content)
				require.Greater(t, policyCalls.Load(), before)
			})
		}
	})
	t.Run("deployment comparison without preview scope", func(t *testing.T) {
		for _, protocol := range []string{mcpModern, mcpLegacy} {
			t.Run(protocol, func(t *testing.T) {
				session := startSession(t, protocol, "comparison-only", "compare_deployment_candidate")
				instructions := session.InitializeResult().Instructions
				require.Contains(t, instructions, "What changes if I deploy this candidate? Use compare_deployment_candidate.")
				require.NotContains(t, instructions, "preview_deployment_targets")
				for tool, err := range session.Tools(t.Context(), nil) {
					require.NoError(t, err)
					require.Equal(t, "compare_deployment_candidate", tool.Name)
				}
				result := call(t, session, "compare_deployment_candidate", map[string]any{
					"path": map[string]any{"project_slug": "finance", "environment_slug": "production", "pipeline_slug": "settlement"},
					"body": json.RawMessage(`{"metadata":{"slug":"settlement","name":"Settlement"},"steps":[{"kind":"query","slug":"fetch-payments","query":{"data_source_ref":"payments","operation_type":"sql","operation_ref":"read-nightly"}}]}`),
				})
				require.False(t, result.IsError, "%v", result.Content)
			})
		}
	})
	t.Run("What changes if I deploy this candidate?", func(t *testing.T) {
		session := startSession(t, mcpModern, "fixture", "compare_deployment_candidate", "preview_deployment_targets")
		args := map[string]any{
			"path": map[string]any{"project_slug": "finance", "environment_slug": "production", "pipeline_slug": "settlement"},
			"body": json.RawMessage(`{"metadata":{"slug":"settlement","name":"Settlement"},"steps":[{"kind":"query","slug":"fetch-payments","query":{"data_source_ref":"payments","operation_type":"sql","operation_ref":"read-nightly"}}]}`),
		}
		result := call(t, session, "compare_deployment_candidate", args)
		content, err := json.Marshal(result.Content)
		require.NoError(t, err)
		require.False(t, result.IsError, "%s", content)
		raw, err := json.Marshal(result.StructuredContent)
		require.NoError(t, err)
		for _, fact := range []string{`"deployment_revision":17`, "baseline-17", "candidate-fixture", "Changes the saved query reference"} {
			require.Contains(t, string(raw), fact)
		}
		preview := call(t, session, "preview_deployment_targets", map[string]any{
			"path": args["path"], "body": map[string]any{"spec_hash": "candidate-fixture"},
		})
		require.False(t, preview.IsError)
		previewJSON, err := json.Marshal(preview.StructuredContent)
		require.NoError(t, err)
		require.Contains(t, string(previewJSON), "preview-fixture-digest")
		denyAuthored = true
		denied := call(t, session, "compare_deployment_candidate", args)
		require.True(t, denied.IsError)
		require.Contains(t, denied.Content[0].(*mcp.TextContent).Text, "AUTH_FORBIDDEN")
		require.NotContains(t, denied.Content[0].(*mcp.TextContent).Text, "baseline-17")
	})
}
