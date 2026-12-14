package main

import (
	"bytes"
	_ "embed"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/getkin/kin-openapi/openapi3"

	apischema "github.com/Braidplane/braidplane-core/api-schema"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	corehttp "github.com/Braidplane/braidplane-core/transport/http"
)

//go:embed coverage.csv
var coverageCSV string

type binding struct {
	Method      string   `json:"method"`
	Path        string   `json:"path"`
	Scope       string   `json:"scope"`
	Principals  []string `json:"principals"`
	Permissions []string `json:"permissions,omitempty"`
	Selectors   []string `json:"selectors,omitempty"`
	Conditions  string   `json:"conditions,omitempty"`
}

type catalogEntry struct {
	ID               string  `json:"id"`
	Status           string  `json:"status"`
	Workflow         string  `json:"workflow,omitempty"`
	Effects          string  `json:"effects,omitempty"`
	SensitiveChannel string  `json:"sensitiveChannel,omitempty"`
	Acceptance       string  `json:"acceptance"`
	PendingVariant   string  `json:"pendingVariant,omitempty"`
	Tool             string  `json:"tool,omitempty"`
	Policy           binding `json:"policy"`
}

type catalog struct {
	Version    string                           `json:"catalogVersion"`
	Operations []catalogEntry                   `json:"operations"`
	Tools      []corehttp.MCPPublicToolContract `json:"tools"`
}

const (
	catalogPath       = "docs-public/api/mcp-coverage.json"
	referencePath     = "docs-public/api/mcp-tools.md"
	coverageCSVHeader = "id,status,workflow,effects,sensitive_channel,acceptance"
	restCSVHeader     = "operation,method,route,class,principal,permissions,conditions,selectors"
	uiCSVHeader       = "method,route,principal,backend operation IDs and local actions (excludes shared page chrome)"
)

func main() {
	check := flag.Bool("check", false, "verify generated files are current")
	complete := flag.Bool("require-complete", false, "fail if any Core operation still needs policy, an adapter, or variant coverage")
	flag.Parse()
	err := generate(".", *check || *complete)
	if err == nil && *complete {
		err = checkComplete(".")
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func checkComplete(root string) error {
	result, err := collect(root)
	if err != nil {
		return err
	}
	return requireCompleteCoverage(result.Operations)
}

func requireCompleteCoverage(operations []catalogEntry) error {
	policy, adapters, variants := 0, 0, 0
	for _, entry := range operations {
		switch entry.Status {
		case "pending_adapter":
			adapters++
		case "pending_policy":
			policy++
		case "partial_tool":
			variants++
		}
	}
	if policy+adapters+variants != 0 {
		return xerror.Unexpected().Detailf("MCP coverage incomplete: %d operations need adapters, %d need delegated policy, and %d have pending variants", adapters, policy, variants)
	}
	return nil
}

func generate(root string, check bool) error {
	catalog, err := collect(root)
	if err != nil {
		return err
	}
	raw, err := json.MarshalIndent(catalog, "", "  ")
	if err != nil {
		return xerror.Wrapf("encode public MCP catalog: %w", err)
	}
	for _, artifact := range []struct {
		path string
		data []byte
	}{
		{catalogPath, append(raw, '\n')},
		{referencePath, []byte(renderReference(catalog))},
	} {
		path := filepath.Join(root, artifact.path)
		if check {
			current, err := os.ReadFile(path) // #nosec G304 -- Paths are fixed repository artifact names.
			if err != nil {
				return xerror.Wrapf("read %s: %w", artifact.path, err)
			}
			if !bytes.Equal(artifact.data, current) {
				return xerror.Unexpected().Detailf("%s is stale; run task generate-mcp", artifact.path)
			}
		} else if err := os.WriteFile(path, artifact.data, 0o644); err != nil { // #nosec G306 -- Generated public documentation.
			return xerror.Wrapf("write %s: %w", artifact.path, err)
		}
	}
	return nil
}

func collect(root string) (catalog, error) {
	doc, err := openapi3.NewLoader().LoadFromData(apischema.Source())
	if err != nil {
		return catalog{}, xerror.Wrapf("read public Core OpenAPI: %w", err)
	}
	rest, err := readMatrix(filepath.Join(root, "service/authorization/operations.csv"), restCSVHeader)
	if err != nil {
		return catalog{}, err
	}
	policy, err := publicOperationPolicy(doc, rest)
	if err != nil {
		return catalog{}, err
	}
	ui, err := readMatrix(filepath.Join(root, "frontend/authorization_matrix.csv"), uiCSVHeader)
	if err != nil {
		return catalog{}, err
	}
	for _, row := range ui {
		if row[2] == "retired" {
			continue
		}
		for _, action := range strings.Split(row[3], ", ") {
			if !strings.HasPrefix(action, "local: ") {
				continue
			}
			id := "UI " + row[0] + " " + row[1]
			if _, duplicate := policy[id]; duplicate {
				return catalog{}, xerror.Unexpected().Detailf("multiple local UI actions for %s; the MCP inventory allows one local action per method and route", id)
			}
			policy[id] = binding{Method: row[0], Path: row[1], Scope: "browser or protocol route", Principals: strings.Split(row[2], ", "), Conditions: action}
		}
	}
	rows, err := readRows("cmd/mcpcatalog/coverage.csv", strings.NewReader(coverageCSV), coverageCSVHeader)
	if err != nil {
		return catalog{}, err
	}
	tools, err := corehttp.PublicMCPToolContracts()
	if err != nil {
		return catalog{}, err
	}
	result := catalog{Version: corehttp.MCPCatalogVersion, Tools: tools}
	entries, err := classify(policy, rows, tools)
	if err != nil {
		return catalog{}, err
	}
	result.Operations = entries
	return result, nil
}

func publicOperationPolicy(doc *openapi3.T, rest [][]string) (map[string]binding, error) {
	policy := make(map[string]binding, len(rest))
	for _, row := range rest {
		if _, duplicate := policy[row[0]]; duplicate {
			return nil, xerror.Unexpected().Detailf("duplicate Core policy operation %s", row[0])
		}
		policy[row[0]] = binding{
			Method: row[1], Path: row[2], Scope: row[3], Principals: strings.Split(row[4], ", "),
			Permissions: strings.Fields(row[5]), Conditions: row[6], Selectors: strings.Fields(row[7]),
		}
	}
	seen := map[string]bool{}
	for path, item := range doc.Paths.Map() {
		for method, operation := range item.Operations() {
			b, found := policy[operation.OperationID]
			if !found || seen[operation.OperationID] || b.Method != method {
				return nil, xerror.Unexpected().Detailf("unmapped or duplicate OpenAPI operation %s %s (%s)", method, path, operation.OperationID)
			}
			if route := openAPIPath(b.Path); route != path {
				return nil, xerror.Unexpected().Detailf("Core policy path %s does not match OpenAPI path %s for %s", route, path, operation.OperationID)
			}
			seen[operation.OperationID] = true
			b.Path = path
			policy[operation.OperationID] = b
		}
	}
	if len(seen) != len(policy) {
		return nil, xerror.Unexpected().Detail("Core authorization inventory contains unrecognized public OpenAPI operations")
	}
	return policy, nil
}

func classify(policy map[string]binding, rows [][]string, tools []corehttp.MCPPublicToolContract) ([]catalogEntry, error) {
	byOperation := make(map[string]corehttp.MCPPublicToolContract, len(tools))
	names := make(map[string]bool, len(tools))
	for _, tool := range tools {
		_, known := policy[tool.Operation]
		_, duplicateOperation := byOperation[tool.Operation]
		if !known || duplicateOperation || tool.Name == "" || names[tool.Name] {
			return nil, xerror.Unexpected().Detailf("unknown or duplicate Core MCP binding %s (%s)", tool.Name, tool.Operation)
		}
		byOperation[tool.Operation], names[tool.Name] = tool, true
	}

	entries := make(map[string]catalogEntry, len(rows))
	for _, row := range rows {
		id, status := row[0], row[1]
		mapping, exists := policy[id]
		if !exists || entries[id].ID != "" {
			return nil, xerror.Unexpected().Detailf("unrecognized or duplicate MCP coverage entry: %q", id)
		}
		entry := catalogEntry{ID: id, Status: status, Workflow: row[2], Effects: row[3], SensitiveChannel: row[4], Acceptance: row[5], Policy: mapping}
		tool := byOperation[id]
		isTool := status == "tool" || status == "partial_tool"
		delegated := slices.Contains(mapping.Principals, "delegated user") || slices.Contains(mapping.Principals, "delegated machine")
		switch status {
		case "tool", "partial_tool":
			if tool.Name == "" || tool.Contract.Path != mapping.Path || tool.Contract.Method != mapping.Method {
				return nil, xerror.Unexpected().Detailf("missing or inconsistent tool mapping for %s", id)
			}
			if status == "partial_tool" {
				entry.PendingVariant = strings.TrimSpace(entry.Acceptance)
				if entry.PendingVariant == "" {
					return nil, xerror.Unexpected().Detailf("missing pending variant for %s", id)
				}
			}
			entry.Tool, entry.Effects, entry.Acceptance = tool.Name, tool.Effect, tool.Acceptance
		case "workflow_stage", "credential_boundary":
			if entry.Workflow == "" {
				return nil, xerror.Unexpected().Detailf("missing workflow mapping for %s", id)
			}
		case "pending_adapter", "pending_policy", "unsupported":
		default:
			return nil, xerror.Unexpected().Detailf("unknown MCP coverage status %q for %s", status, id)
		}
		account := slices.Contains(mapping.Principals, "delegated account")
		accountOrganizations := mapping.Scope == "pre-tenant" && mapping.Path == "/organizations" &&
			((id == "listOrganizations" && mapping.Method == "GET") || (id == "createOrganization" && mapping.Method == "POST"))
		accountScope := mapping.Scope == "self" || accountOrganizations
		if account && (delegated || !accountScope || authorization.DelegationScopeKey(authorization.SourceDelegatedAccount, id) == "") {
			return nil, xerror.Unexpected().Detailf("invalid delegated account policy for %s", id)
		}
		instance := slices.Contains(mapping.Principals, string(authorization.SourceDelegatedInstance))
		if instance && (delegated || account || mapping.Scope != "global" ||
			authorization.DelegationScopeKey(authorization.SourceDelegatedInstance, id) == "") {
			return nil, xerror.Unexpected().Detailf("invalid delegated instance policy for %s", id)
		}
		if status == "credential_boundary" && (delegated || account || instance) {
			return nil, xerror.Unexpected().Detailf("credential boundary has delegated policy for %s", id)
		}
		if (isTool || status == "pending_adapter") && !account && !instance {
			if !delegated {
				return nil, xerror.Unexpected().Detailf("missing delegated policy for %s", id)
			}
			if mapping.Scope != "tenant" || len(mapping.Selectors) == 0 {
				return nil, xerror.Unexpected().Detailf("missing tenant authorization selector for %s", id)
			}
		}
		if entry.Acceptance == "" || (!isTool && tool.Name != "") {
			return nil, xerror.Unexpected().Detailf("missing acceptance evidence or unclassified tool for %s", id)
		}
		entries[id] = entry
	}

	result := make([]catalogEntry, 0, len(policy))
	for _, id := range slices.Sorted(maps.Keys(policy)) {
		entry, ok := entries[id]
		if !ok {
			return nil, xerror.Unexpected().Detailf("missing coverage classification for %s", id)
		}
		result = append(result, entry)
	}
	return result, nil
}

func openAPIPath(route string) string {
	segments := strings.Split(route, "/")
	for i, segment := range segments {
		if parameter, ok := strings.CutPrefix(segment, ":"); ok {
			name, suffix, hasSuffix := strings.Cut(parameter, `\:`)
			segments[i] = "{" + name + "}"
			if hasSuffix {
				segments[i] += ":" + suffix
			}
		} else {
			segments[i] = strings.ReplaceAll(segment, `\:`, ":")
		}
	}
	return strings.Join(segments, "/")
}

func readMatrix(path, header string) ([][]string, error) {
	data, err := os.ReadFile(path) // #nosec G304 -- The caller supplies one of two fixed repository inventory names.
	if err != nil {
		return nil, xerror.Wrapf("read authorization inventory: %w", err)
	}
	return readRows(path, bytes.NewReader(data), header)
}

func readRows(path string, r io.Reader, header string) ([][]string, error) {
	expected := strings.Split(header, ",")
	reader := csv.NewReader(r)
	reader.FieldsPerRecord = len(expected)
	rows, err := reader.ReadAll()
	if err != nil {
		return nil, xerror.Wrapf("read %s: expected %d columns: %w", path, len(expected), err)
	}
	if len(rows) == 0 {
		return nil, xerror.Unexpected().Detailf("empty catalog input: %s", path)
	}
	if !slices.Equal(rows[0], expected) {
		return nil, xerror.Unexpected().Detailf("unexpected CSV header in %s; expected %s", path, header)
	}
	return rows[1:], nil
}

func renderReference(catalog catalog) string {
	var out strings.Builder
	out.WriteString("# MCP tools\n\n<!-- Generated by task generate-mcp. -->\n\n")
	fmt.Fprintf(&out, "Catalog format version %s. Each tool uses the organization bound to the OAuth access grant.\n\n", catalog.Version)
	out.WriteString("Call `tools/list` to discover tools available to your grant on the running installation.\n")
	out.WriteString("Each call checks permission again for the selected resource.\n")
	out.WriteString("A tool call can return HTTP 200 with a JSON-RPC result whose `isError` field is true. Transport failures use HTTP error statuses.\n\n")
	out.WriteString("For `VALIDATION_FAILED`, check the field paths in the message against the tool input schema. For example, `list_projects` requires `query.limit` to be at least 1 when provided. For `compare_deployment_candidate`, put `metadata` and `steps` directly under `body`.\n\n")
	out.WriteString("MCP is disabled by default. An administrator enables `MCP_OAUTH_ENABLED` on both the API and frontend.\n")
	out.WriteString("Use `POST /api/mcp` over HTTPS with an OAuth access token for this installation.\n")
	out.WriteString("Set `Content-Type: application/json` and `Accept: application/json, text/event-stream` on POST requests.\n")
	out.WriteString("Send one JSON-RPC message per POST. The standard request limit is 65,536 bytes. The `create_odcs_revision` tool allows a 2 MiB request body for a document up to 1 MiB. Requests over the applicable limit return HTTP 413.\n\n")
	out.WriteString("For MCP 2026-07-28, use the headers and per-request metadata below. Replace the host and OAuth access token with your installation's values. Use an organization-bound grant with permission to read that organization. Let your HTTP client set the body length.\n\n")
	out.WriteString("```http\n" + `
POST /api/mcp HTTP/1.1
Host: core.example.test
Authorization: Bearer <access-token>
Content-Type: application/json
Accept: application/json, text/event-stream
MCP-Protocol-Version: 2026-07-28
Mcp-Method: tools/call
Mcp-Name: get_organization

{
  "jsonrpc": "2.0",
  "id": 1,
  "method": "tools/call",
  "params": {
    "name": "get_organization",
    "arguments": {},
    "_meta": {
      "io.modelcontextprotocol/protocolVersion": "2026-07-28",
      "io.modelcontextprotocol/clientCapabilities": {},
      "io.modelcontextprotocol/clientInfo": {"name": "example-client", "version": "1"}
    }
  }
}
` + "```\n\n")
	out.WriteString("For MCP 2025-11-25, start with `initialize` and then send `notifications/initialized`. Send `MCP-Protocol-Version: 2025-11-25` after initialization.\n\n")
	out.WriteString("The product version is separate from the protocol revision and catalog format. Builds without embedded revision metadata report `development`.\n\n")
	out.WriteString("The [coverage catalog](mcp-coverage.json) includes input and output schemas, public operations, browser workflow stages and pending coverage.\n\n")
	out.WriteString("Set up data sources in Core’s **Data sources** screen. Use its forms to test draft settings and enter or replace credentials. For an OAuth connection, complete provider consent in the browser. Keep credentials and consent codes out of MCP tool arguments.\n\n")
	variants := make(map[string]string)
	for _, operation := range catalog.Operations {
		if operation.PendingVariant != "" {
			variants[operation.ID] = operation.PendingVariant
		}
	}
	for _, tool := range catalog.Tools {
		fmt.Fprintf(&out, "## `%s`\n\n%s\n\n", tool.Name, tool.Contract.Description)
		fmt.Fprintf(&out, "OpenAPI operation `%s` uses `%s %s`.\n\n", tool.Operation, tool.Contract.Method, tool.Contract.Path)
		if variant := variants[tool.Operation]; variant != "" {
			fmt.Fprintf(&out, "**Not covered:** %s\n\n", variant)
		}
		out.WriteString("REST responses\n\n")
		for _, response := range tool.Contract.Responses {
			fmt.Fprintf(&out, "- `%s` %s\n", response.Status, response.Description)
		}
		out.WriteByte('\n')
		if tool.Contract.BodyExample != nil {
			renderJSONExample(&out, "Request body in tool arguments", map[string]any{"body": tool.Contract.BodyExample})
		}
		for _, example := range tool.Contract.BodyExamples {
			renderJSONExample(&out, "Request body in tool arguments ("+example.Name+")", map[string]any{"body": example.Value})
		}
		for _, response := range tool.Contract.Responses {
			if response.Status != tool.SuccessStatus {
				continue
			}
			if response.Example != nil {
				renderJSONExample(&out, "MCP structured result", response.Example)
			}
			for _, example := range response.Examples {
				renderJSONExample(&out, "MCP structured result ("+example.Name+")", example.Value)
			}
			if response.Status == "204" {
				renderJSONExample(&out, "MCP structured result", struct{}{})
			}
		}
	}
	return strings.TrimRight(out.String(), "\n") + "\n"
}

func renderJSONExample(out *strings.Builder, label string, example any) {
	raw, err := json.MarshalIndent(example, "", "  ")
	if err != nil {
		panic(err)
	}
	fmt.Fprintf(out, "**%s**\n\n```json\n%s\n```\n\n", label, raw)
}
