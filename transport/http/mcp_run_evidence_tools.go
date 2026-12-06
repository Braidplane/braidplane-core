package http

import (
	"context"
	"encoding/json"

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
	return prepareMCPRunEvidence(s, raw, s.getRunDetail)
}

func (s *server) prepareMCPGetPipelineRunCompletion(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPRunEvidence(s, raw, s.getRunCompletion)
}

func (s *server) prepareMCPGetPipelineRunConnected(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPRunEvidence(s, raw, s.getRunConnected)
}

func (s *server) prepareMCPListPipelineRunTriggerRetryAttempts(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPRunEvidence(s, raw, s.listRunTriggerRetryAttempts)
}
