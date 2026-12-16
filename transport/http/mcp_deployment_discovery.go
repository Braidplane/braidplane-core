package http

import "context"

func mcpDeploymentComparisonInstructions(ctx context.Context, entries []mcpCatalogEntry) string {
	if !mcpToolsListed(ctx, entries, "compare_deployment_candidate") {
		return ""
	}
	tools := "compare_deployment_candidate"
	evidence := "Use project_slug, environment_slug, and pipeline_slug in each path. Pass the candidate spec in the comparison body. Cite the deployment revision, both version hashes, and the findings."
	if mcpToolsListed(ctx, entries, "preview_deployment_targets") {
		tools += " then preview_deployment_targets"
		evidence += " For a saved version, preview with candidate_spec_hash as body.spec_hash, or use the known saved hash if comparison is unavailable. Cite the preview digest and target changes when available." +
			" Report no existing deployment only when current_targets_status is no_deployment. If it is unavailable, state that target changes cannot be determined." +
			" Repeat the comparison if the preview reports a new revision. For an unsaved candidate, report the comparison and explain that target preview requires a saved version."
	}
	return "What changes if I deploy this candidate? Use " + tools + ".\n" + evidence
}
