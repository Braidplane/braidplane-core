package http

import (
	"context"
	"encoding/json"
	"strings"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

func delegatedProjectBackendToolSchema(raw json.RawMessage) (json.RawMessage, error) {
	var schema map[string]json.RawMessage
	if err := json.Unmarshal(raw, &schema); err != nil {
		return nil, err
	}
	schema["allOf"] = json.RawMessage(`[{"properties":{"body":{"required":["expected_repository"],"properties":{"mode":{"const":"adopt_existing"}}}}}]`)
	return json.Marshal(schema)
}

func (s *server) delegatedProjectBackendAvailable() bool {
	service, ok := s.projectsService.(interface{ SupportsDelegatedBackendAdoption() bool })
	return ok && service.SupportsDelegatedBackendAdoption() && s.admissionService != nil
}

func (s *server) prepareMCPProjectPipelineBackend(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[api.SetProjectPipelineBackendRequest, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	body := args.Body
	expected := strings.TrimSpace(stringValue(body.ExpectedRepository))
	if expected == "" || string(body.Mode) != model.SetProjectPipelineBackendModeAdoptExisting.String() {
		return MCPInvocation{}, xerror.ValidationFailed().Detail("adopt_existing and expected_repository are required")
	}
	source, err := slug.New(body.DataSourceSlug)
	if err != nil {
		return MCPInvocation{}, err
	}
	project := args.Path.Project
	invocation := MCPInvocation{
		Action: model.Update, Resource: model.ResourceProjects,
		Target: model.AuthorizationTarget{Kind: "projects", Slug: project},
		AdditionalChecks: []MCPAdditionalCheck{{
			Action: model.Read, Resource: model.ResourceDataSources,
			Target: model.AuthorizationTarget{Kind: "datasources", Slug: source},
		}},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			if err := chargeMCPOrganizationAbuseControl(ctx, org.String(), "pipeline.reconcile"); err != nil {
				return nil, err
			}
			ctx = authorization.WithPipelineInputAuthorization(ctx, s.authorizationService, "setProjectPipelineBackend")
			result, err := s.projectsService.SetProjectPipelineBackend(ctx, org, project, model.SetProjectPipelineBackend{
				DataSourceSlug: source, Mode: model.SetProjectPipelineBackendModeAdoptExisting,
				ExpectedRepository: expected, ExpectedProjectUpdatedAt: body.ExpectedProjectUpdatedAt,
				TrackedBranch: body.TrackedBranch, PipelineDir: body.PipelineDir,
			})
			if err != nil {
				return nil, err
			}
			return projectToHTTP(*result), nil
		},
	}
	if body.ExpectedProjectUpdatedAt != nil {
		invocation.AdditionalChecks = append(invocation.AdditionalChecks, MCPAdditionalCheck{
			Action: model.Update, Resource: model.ResourcePipelines, Target: invocation.Target,
		})
	}
	return invocation, nil
}
