package http

import (
	"context"
	"slices"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func mcpDeploymentDiscoveryMiddleware(entries []mcpCatalogEntry) mcp.Middleware {
	return func(next mcp.MethodHandler) mcp.MethodHandler {
		return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
			result, err := next(ctx, method, req)
			if err != nil {
				return result, err
			}
			var instructions *string
			switch info := result.(type) {
			case *mcp.DiscoverResult:
				info.Cacheable = mcp.Cacheable{CacheScope: "private"}
				instructions = &info.Instructions
			case *mcp.InitializeResult:
				instructions = &info.Instructions
			default:
				return result, nil
			}
			if guide := mcpDeploymentComparisonInstructions(ctx, entries); guide != "" {
				if *instructions != "" {
					*instructions += "\n"
				}
				*instructions += guide
			}
			return result, nil
		}
	}
}

func mcpDeploymentComparisonInstructions(ctx context.Context, entries []mcpCatalogEntry) string {
	listed := func(name string) bool {
		return slices.ContainsFunc(entries, func(entry mcpCatalogEntry) bool {
			return entry.Name == name && entry.listed(ctx)
		})
	}
	if !listed("compare_deployment_candidate") {
		return ""
	}
	tools := "compare_deployment_candidate"
	evidence := "Use project_slug, environment_slug, and pipeline_slug in each path. Pass the candidate spec in the comparison body. Cite the deployment revision, both version hashes, and the findings."
	if listed("preview_deployment_targets") {
		tools += " then preview_deployment_targets"
		evidence += " For a saved version, preview with candidate_spec_hash as body.spec_hash, or use the known saved hash if comparison is unavailable. Cite the preview digest and target changes when available." +
			" Report no existing deployment only when current_targets_status is no_deployment. If it is unavailable, state that target changes cannot be determined." +
			" Repeat the comparison if the preview reports a new revision. For an unsaved candidate, report the comparison and explain that target preview requires a saved version."
	}
	return "What changes if I deploy this candidate? Use " + tools + ".\n" + evidence
}
