package http

import (
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

func prepareMCPRunEvidence[Result any](s *server, raw json.RawMessage, read func(context.Context, runEvidenceAccess, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (Result, error)) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[struct{}, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return path.read("runs", path.Run, func(ctx context.Context, org slug.Slug) (any, error) {
		input, ok := ctx.Value(mcpPolicyInputKey{}).(authorization.Input)
		if !ok {
			return nil, xerror.Unexpected().Detail("MCP run evidence is missing its authorized operation")
		}
		access := runEvidenceAccess{server: s, input: input}
		return read(ctx, access, org, path.Project, path.Environment, path.Run)
	}), nil
}

func (s *server) prepareMCPGetPipelineRun(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPRunEvidence(s, raw, func(ctx context.Context, access runEvidenceAccess, org, project, environment, run slug.Slug) (api.PipelineRunRecord, error) {
		result, err := s.getRunDetail(ctx, access, org, project, environment, run)
		if err != nil {
			return api.PipelineRunRecord{}, err
		}
		err = boundMCPRunDetail(&result)
		return result, err
	})
}

func (s *server) prepareMCPGetPipelineRunCompletion(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPRunEvidence(s, raw, func(ctx context.Context, access runEvidenceAccess, org, project, environment, run slug.Slug) (*api.PipelineRunCompletion, error) {
		result, err := s.getRunCompletion(ctx, access, org, project, environment, run)
		if err != nil {
			return nil, err
		}
		return result, boundMCPRunCompletion(result)
	})
}

func (s *server) prepareMCPGetPipelineRunConnected(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPRunEvidence(s, raw, func(ctx context.Context, access runEvidenceAccess, org, project, environment, run slug.Slug) (api.PipelineRunConnected, error) {
		result, err := s.getRunConnected(ctx, access, org, project, environment, run)
		if err != nil {
			return api.PipelineRunConnected{}, err
		}
		err = boundMCPConnectedRuns(&result)
		return result, err
	})
}

func (s *server) prepareMCPListPipelineRunTriggerRetryAttempts(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPRunEvidence(s, raw, s.listRunTriggerRetryAttempts)
}

func boundMCPRunDetail(result *api.PipelineRunRecord) error {
	encoded, err := json.Marshal(result)
	if err != nil || len(encoded) <= mcpMaxToolResultBytes {
		return err
	}
	result.DiagnosticsTruncated = new(true)
	if composition := result.Composition; composition != nil {
		if err := boundMCPRunEvidenceItems(result, &composition.Targets); err != nil {
			return err
		}
		if err := boundMCPRunEvidenceItems(result, &composition.Operations); err != nil {
			return err
		}
		if err := boundMCPRunEvidenceItems(result, &composition.Pins); err != nil {
			return err
		}
	}
	if result.Timeline.StructuralChecks != nil {
		if err := boundMCPRunEvidenceItems(result, result.Timeline.StructuralChecks); err != nil {
			return err
		}
	}
	if err := boundMCPRunEvidenceItems(result, &result.Timeline.Snapshots); err != nil {
		return err
	}
	if err := boundMCPRunEvidenceItems(result, &result.Timeline.Events); err != nil {
		return err
	}
	return boundMCPRunEvidenceItems(result, &result.IncrementalDiagnostics.Sources)
}

func boundMCPRunCompletion(result *api.PipelineRunCompletion) error {
	count := len(result.Children)
	if err := boundMCPRunEvidenceItems(result, &result.Children); err != nil {
		return err
	}
	if len(result.Children) < count {
		result.Truncated = new(true)
	}
	return nil
}

func boundMCPConnectedRuns(result *api.PipelineRunConnected) error {
	nodes := result.Nodes
	if err := boundMCPRunEvidenceItems(result, &result.Nodes); err != nil {
		return err
	}
	if len(result.Nodes) == len(nodes) {
		return nil
	}
	result.Truncated = true
	if len(result.Nodes) != 0 {
		return nil
	}
	// Keep the selected run even when its own decisions exceed the graph budget.
	result.Nodes = nodes[:1]
	completion := &result.Nodes[0].Completion
	completion.Truncated = new(true)
	return boundMCPRunEvidenceItems(result, &completion.Children)
}

func boundMCPRunEvidenceItems[Item any](result any, items *[]Item) error {
	encoded, err := json.Marshal(result)
	if err != nil || len(encoded) <= mcpMaxToolResultBytes {
		return err
	}
	all := *items
	*items = all[:0]
	encoded, err = json.Marshal(result)
	if err != nil {
		return err
	}
	remaining := mcpMaxToolResultBytes - len(encoded)
	for index, item := range all {
		encoded, err := json.Marshal(item)
		if err != nil {
			return err
		}
		size := len(encoded)
		if index > 0 {
			size++ // The JSON array separates items with a comma.
		}
		if size > remaining {
			break
		}
		remaining -= size
		*items = all[:index+1]
	}
	return nil
}
