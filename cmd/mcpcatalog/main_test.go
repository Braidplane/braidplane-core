package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/stretchr/testify/require"

	corehttp "github.com/Braidplane/braidplane-core/transport/http"
)

func TestMCPCatalogFreshness(t *testing.T) {
	require.NoError(t, generate("../..", true))
}

func TestMCPCatalogCheckRejectsStaleCommittedFiles(t *testing.T) {
	rootDir := t.TempDir()
	root, err := os.OpenRoot(rootDir)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, root.Close()) })
	for _, name := range []string{"service/authorization/operations.csv", "frontend/authorization_matrix.csv", catalogPath, referencePath} {
		contents, err := os.ReadFile(filepath.Join("../..", name))
		require.NoError(t, err)
		require.NoError(t, root.MkdirAll(filepath.Dir(name), 0o750))
		require.NoError(t, root.WriteFile(name, contents, 0o600))
	}
	for _, name := range []string{catalogPath, referencePath} {
		t.Run(name, func(t *testing.T) {
			original, err := root.ReadFile(name)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, root.WriteFile(name, original, 0o600)) })
			stale := []byte("stale catalog artifact\n")
			require.NoError(t, root.WriteFile(name, stale, 0o600))
			require.ErrorContains(t, generate(rootDir, true), name+" is stale")
			contents, err := root.ReadFile(name)
			require.NoError(t, err)
			require.Equal(t, stale, contents)
		})
	}
}

func TestMCPClassificationRejectsCoverageDrift(t *testing.T) {
	policy := map[string]binding{"newAction": {Method: "POST"}}
	_, err := classify(policy, nil, nil)
	require.ErrorContains(t, err, "missing coverage classification")
	_, err = classify(policy, [][]string{{"newAction", "workflow_stage", "", "write", "", "Verify scope"}}, nil)
	require.ErrorContains(t, err, "missing workflow mapping")
	_, err = classify(policy, [][]string{{"newAction", "tool", "", "", "", ""}}, nil)
	require.ErrorContains(t, err, "missing or inconsistent tool mapping")
	_, err = classify(policy, nil, []corehttp.MCPPublicToolContract{{Operation: "newAction"}})
	require.ErrorContains(t, err, "unknown or duplicate Core MCP binding")
	_, err = classify(policy, nil, []corehttp.MCPPublicToolContract{
		{Name: "new_action", Operation: "newAction"}, {Name: "another_action", Operation: "newAction"},
	})
	require.ErrorContains(t, err, "unknown or duplicate Core MCP binding")
}

func TestMCPClassificationRequiresDelegatedToolPolicy(t *testing.T) {
	tools, err := corehttp.PublicMCPToolContracts()
	require.NoError(t, err)
	require.NotEmpty(t, tools)
	tool := tools[0]
	rows := [][]string{{tool.Operation, "tool", "", "", "", ""}}
	for _, principal := range []string{"session", "delegated user", "delegated machine"} {
		t.Run(principal, func(t *testing.T) {
			policy := map[string]binding{tool.Operation: {
				Method: tool.Contract.Method, Path: tool.Contract.Path, Principals: []string{principal},
				Scope: "tenant", Selectors: []string{"pipelines:read=deployed_pipelines"},
			}}
			_, err := classify(policy, rows, tools[:1])
			if principal == "session" {
				require.ErrorContains(t, err, "missing delegated policy")
			} else {
				require.NoError(t, err)
				mapping := policy[tool.Operation]
				mapping.Selectors = nil
				policy[tool.Operation] = mapping
				_, err = classify(policy, rows, tools[:1])
				require.ErrorContains(t, err, "missing tenant authorization selector")
			}
		})
	}
}

func TestMCPClassificationRejectsCredentialBoundaryForDelegatedPolicy(t *testing.T) {
	rows := [][]string{{"newAction", "credential_boundary", "Core security", "write", "", "Verify scope"}}
	for _, principal := range []string{"session", "delegated user", "delegated machine"} {
		t.Run(principal, func(t *testing.T) {
			policy := map[string]binding{"newAction": {Method: "POST", Principals: []string{principal}}}
			_, err := classify(policy, rows, nil)
			if principal == "session" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, "credential boundary has delegated policy")
		})
	}
}

func TestMCPCatalogRejectsMalformedInputs(t *testing.T) {
	require.Equal(t, "/projects/{slug}:deploy/plan:latest", openAPIPath(`/projects/:slug\:deploy/plan\:latest`))
	_, err := readRows("coverage.csv", strings.NewReader("one,two,three,four,five\na,b,c,d,e\n"), coverageCSVHeader)
	require.ErrorContains(t, err, "read coverage.csv: expected 6 columns")
	const reordered = "id,status,workflow,sensitive_channel,effects,acceptance"
	_, err = readRows("coverage.csv", strings.NewReader(reordered+"\n"), coverageCSVHeader)
	require.ErrorContains(t, err, "unexpected CSV header in coverage.csv")
	doc, err := openapi3.NewLoader().LoadFromData([]byte(`
openapi: 3.0.4
info: {title: Test, version: "1"}
paths:
  /projects/{project_slug}:
    get:
      operationId: getProject
      responses:
        "200": {description: OK}
`))
	require.NoError(t, err)
	rest := [][]string{{"getProject", "GET", "/projects/:project_slug", "tenant", "delegated user", "", "", ""}}
	_, err = publicOperationPolicy(doc, rest)
	require.NoError(t, err)
	rest[0][2] = "/projects"
	_, err = publicOperationPolicy(doc, rest)
	require.ErrorContains(t, err, "Core policy path /projects does not match OpenAPI path /projects/{project_slug}")
}

func TestPartialToolRecordsMissingVariantAndFailsCompleteCheck(t *testing.T) {
	tools, err := corehttp.PublicMCPToolContracts()
	require.NoError(t, err)
	require.NotEmpty(t, tools)
	tool := tools[0]
	policy := map[string]binding{tool.Operation: {
		Method: tool.Contract.Method, Path: tool.Contract.Path, Principals: []string{"delegated user"},
		Scope: "tenant", Selectors: []string{"pipelines:update=pipelines"},
	}}
	rows := [][]string{{tool.Operation, "partial_tool", "", "", "", ""}}
	_, err = classify(policy, rows, tools[:1])
	require.ErrorContains(t, err, "missing pending variant")
	rows[0][5] = "Standing authorization remains unavailable."
	entries, err := classify(policy, rows, tools[:1])
	require.NoError(t, err)
	require.Equal(t, tool.Name, entries[0].Tool)
	require.Equal(t, rows[0][5], entries[0].PendingVariant)
	require.ErrorContains(t, requireCompleteCoverage(entries), "1 have pending variants")
	entries[0].Status = "tool"
	require.NoError(t, requireCompleteCoverage(entries))
}

func TestMCPCatalogOmitsRetiredUIRoutes(t *testing.T) {
	inventory, err := collect("../..")
	require.NoError(t, err)
	routes := make(map[string]bool, len(inventory.Operations))
	for _, operation := range inventory.Operations {
		routes[operation.ID] = true
	}
	ui, err := readMatrix("../../frontend/authorization_matrix.csv", uiCSVHeader)
	require.NoError(t, err)
	for _, row := range ui {
		if row[2] == "retired" {
			require.NotContains(t, routes, "UI "+row[0]+" "+row[1])
		}
	}
	require.Contains(t, routes, "UI ANY /api/mcp")
}
