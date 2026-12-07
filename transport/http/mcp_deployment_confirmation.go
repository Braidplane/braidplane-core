package http

import (
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func reviewedDeploymentToolSchema(raw json.RawMessage) (json.RawMessage, error) {
	var schema map[string]any
	if err := json.Unmarshal(raw, &schema); err != nil {
		return nil, err
	}
	definitions, _ := schema["$defs"].(map[string]any)
	body, _ := definitions["PipelineDeploymentRequest"].(map[string]any)
	bodyFields, _ := body["properties"].(map[string]any)
	digest, _ := bodyFields["preview_digest"].(map[string]any)
	if digest == nil {
		return nil, xerror.Unexpected().Detail("MCP deployment schema is missing the preview digest")
	}
	digest["description"] = "Required digest returned by deployment preview. Include the revision returned by preview, including revision 0 for a first deployment."
	schema["allOf"] = json.RawMessage(`[{"properties":{"body":{"required":["preview_digest","expected_revision"]}}}]`)
	return json.Marshal(schema)
}

func (s *server) prepareMCPConfirmPipelineDeployment(raw json.RawMessage) (MCPInvocation, error) {
	type body struct {
		api.PipelineDeploymentRequest
		ExpectedRevision *mcpInteger `json:"expected_revision"`
	}
	args, err := parseMCPPipelineArgs[body, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	request := args.Body.PipelineDeploymentRequest
	request.ExpectedRevision = (*int64)(args.Body.ExpectedRevision)
	target := model.AuthorizationTarget{Kind: "deployment_targets", ProjectSlug: path.Project, EnvironmentSlug: path.Environment, Slug: path.Pipeline}
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourcePipelines, Target: target,
		AdditionalChecks: []MCPAdditionalCheck{
			{Action: model.Read, Target: target},
			{Action: model.Read, Target: model.AuthorizationTarget{Kind: "pipelines", ProjectSlug: path.Project, Slug: path.Pipeline}, Purpose: "authored"},
		},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			actor, err := mcpAuthorizedInput(ctx)
			if err != nil {
				return nil, err
			}
			actor.Action = model.Read
			return s.deployPipeline(ctx, org, path.Project, path.Environment, path.Pipeline, reqctx.AuditActor(ctx), request, s.deploymentPreviewAccessFor(actor))
		},
	}, nil
}
