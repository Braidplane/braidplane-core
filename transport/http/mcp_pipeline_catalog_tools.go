package http

import (
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/executiondelivery"
	pipelinespec "github.com/Braidplane/braidplane-core/pkg/pipeline/spec"
	"github.com/Braidplane/braidplane-core/pkg/ptr"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
)

type mcpPipelinePath struct {
	Project     slug.Slug `json:"project_slug"`
	Environment slug.Slug `json:"environment_slug"`
	Pipeline    slug.Slug `json:"pipeline_slug"`
	Run         slug.Slug `json:"run_slug"`
	Creation    slug.Slug `json:"creation_slug"`
	Report      slug.Slug `json:"report_slug"`
	Validation  slug.Slug `json:"validation_slug"`
	Trigger     slug.Slug `json:"pipeline_trigger_slug"`
	Delivery    string    `json:"delivery_id"`
	SpecHash    string    `json:"spec_hash"`
	Digest      string    `json:"digest"`
}

type mcpPipelineArgs[Body, Query any] struct {
	Path  mcpPipelinePath `json:"path"`
	Body  Body            `json:"body"`
	Query Query           `json:"query"`
}

func parseMCPPipelineArgs[Body, Query any](raw json.RawMessage) (mcpPipelineArgs[Body, Query], error) {
	var args mcpPipelineArgs[Body, Query]
	if err := json.Unmarshal(raw, &args); err != nil {
		return args, err
	}
	if _, err := slug.New(args.Path.Project.String()); err != nil {
		return args, err
	}
	for _, value := range []slug.Slug{args.Path.Environment, args.Path.Pipeline, args.Path.Creation, args.Path.Run, args.Path.Trigger, args.Path.Report, args.Path.Validation} {
		if value != "" {
			if _, err := slug.New(value.String()); err != nil {
				return args, err
			}
		}
	}
	return args, nil
}

func (path mcpPipelinePath) read(kind string, object slug.Slug, execute func(context.Context, slug.Slug) (any, error)) MCPInvocation {
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourcePipelines,
		Target:  model.AuthorizationTarget{Kind: kind, ProjectSlug: path.Project, EnvironmentSlug: path.Environment, Slug: object},
		Execute: execute,
	}
}

func (path mcpPipelinePath) executionScope(org slug.Slug) pipelinesvc.ExecutionScope {
	return pipelinesvc.ExecutionScope{Org: org, Project: path.Project, Environment: path.Environment, Pipeline: path.Pipeline}
}

func (s *server) prepareMCPListPipelines(raw json.RawMessage) (MCPInvocation, error) {
	type query struct {
		api.ListPipelinesParams
		Limit *mcpPageLimit `json:"limit"`
	}
	args, err := parseMCPPipelineArgs[struct{}, query](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	args.Query.ListPipelinesParams.Limit = (*api.LimitParam)(args.Query.Limit)
	path := args.Path
	return path.read("projects", path.Project, func(ctx context.Context, org slug.Slug) (any, error) {
		return s.listPipelines(ctx, org, path.Project, executiondelivery.InitiatingUser(ctx), args.Query.ListPipelinesParams)
	}), nil
}

func (s *server) prepareMCPGetPipeline(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[struct{}, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return path.read("pipelines", path.Pipeline, func(ctx context.Context, org slug.Slug) (any, error) {
		return s.getPipeline(ctx, org, path.Project, path.Pipeline, executiondelivery.InitiatingUser(ctx))
	}), nil
}

func (s *server) prepareMCPGetPipelineDraft(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[struct{}, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return path.read("pipelines", path.Pipeline, func(ctx context.Context, org slug.Slug) (any, error) {
		return s.getPipelineDraft(ctx, org, path.Project, path.Pipeline, executiondelivery.InitiatingUser(ctx))
	}), nil
}

func (s *server) prepareMCPDeletePipelineDraft(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[struct{}, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	invocation := path.read("pipelines", path.Pipeline, func(ctx context.Context, org slug.Slug) (any, error) {
		owner := executiondelivery.InitiatingUser(ctx)
		if owner == "" {
			return nil, apierror.UserPrincipalRequired()
		}
		return struct{}{}, s.pipelinesService.DeleteDraft(ctx, org, path.Project, path.Pipeline, owner, reqctx.AuditActor(ctx))
	})
	invocation.Action = model.Update
	return invocation, nil
}

type mcpDraftProposalReceipt struct {
	ProjectSlug  slug.Slug `json:"project_slug"`
	PipelineSlug slug.Slug `json:"pipeline_slug"`
	Status       string    `json:"status"`
}

func mcpQueueDraftProposal(path mcpPipelinePath, queue func(context.Context, slug.Slug, slug.Slug) error) MCPInvocation {
	invocation := path.read("pipelines", path.Pipeline, func(ctx context.Context, org slug.Slug) (any, error) {
		owner := executiondelivery.InitiatingUser(ctx)
		if owner == "" {
			return nil, apierror.UserPrincipalRequired()
		}
		if err := chargeMCPOrganizationAbuseControl(ctx, org.String(), "pipeline.git"); err != nil {
			return nil, err
		}
		if err := queue(ctx, org, owner); err != nil {
			return nil, err
		}
		return mcpDraftProposalReceipt{ProjectSlug: path.Project, PipelineSlug: path.Pipeline, Status: "queued"}, nil
	})
	invocation.Action = model.Update
	return invocation
}

func (s *server) prepareMCPProposePipelineUpdate(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[json.RawMessage, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	spec, err := pipelineFromUpdateBody(args.Body, path.Pipeline)
	if err != nil {
		return MCPInvocation{}, err
	}
	return mcpQueueDraftProposal(path, func(ctx context.Context, org, owner slug.Slug) error {
		_, err := s.pipelinesService.Update(ctx, org, path.Project, path.Pipeline, owner, reqctx.AuditActor(ctx), spec)
		return err
	}), nil
}

func (s *server) prepareMCPPublishPipelineDraft(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[api.PublishPipelineDraftRequest, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return mcpQueueDraftProposal(path, func(ctx context.Context, org, owner slug.Slug) error {
		return s.pipelinesService.QueueDraftPublication(ctx, org, path.Project, path.Pipeline, owner, reqctx.AuditActor(ctx), args.Body.ExpectedSpecHash, ptr.Value(args.Body.Force))
	}), nil
}

func (s *server) prepareMCPRefreshPipelineDraftProposal(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[struct{}, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return mcpQueueDraftProposal(path, func(ctx context.Context, org, owner slug.Slug) error {
		return s.pipelinesService.QueueDraftProposalRefresh(ctx, org, path.Project, path.Pipeline, owner, reqctx.AuditActor(ctx))
	}), nil
}

func (s *server) prepareMCPListPipelineCreationProposals(raw json.RawMessage) (MCPInvocation, error) {
	type query struct {
		api.ListPipelineCreationProposalsParams
		Limit *mcpPageLimit `json:"limit"`
	}
	args, err := parseMCPPipelineArgs[struct{}, query](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	args.Query.ListPipelineCreationProposalsParams.Limit = (*api.LimitParam)(args.Query.Limit)
	path := args.Path
	return path.read("projects", path.Project, func(ctx context.Context, org slug.Slug) (any, error) {
		owner := executiondelivery.InitiatingUser(ctx)
		if owner == "" {
			return nil, apierror.UserPrincipalRequired()
		}
		return s.listPipelineCreationProposals(ctx, org, path.Project, owner, args.Query.ListPipelineCreationProposalsParams)
	}), nil
}

type mcpPipelineCreationQueue interface {
	QueueCreation(context.Context, slug.Slug, slug.Slug, slug.Slug, model.EventActor, *pipelinespec.Pipeline) (pipelinesvc.CreationReceipt, error)
}

type mcpPipelineCreationReceipt struct {
	CreationSlug slug.Slug                          `json:"creation_slug"`
	ProjectSlug  slug.Slug                          `json:"project_slug"`
	PipelineSlug slug.Slug                          `json:"pipeline_slug"`
	Status       api.PipelineCreationProposalStatus `json:"status"`
}

func (s *server) prepareMCPCreatePipelineProposal(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[json.RawMessage, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	executor, available := s.pipelineCreationsService.(mcpPipelineCreationQueue)
	if !available {
		return MCPInvocation{}, xerror.Unexpected().Detail("pipeline creation queue is unavailable")
	}
	project := args.Path.Project
	return MCPInvocation{
		Action: model.Create, Resource: model.ResourcePipelines,
		Target: model.AuthorizationTarget{Kind: "projects", ProjectSlug: project, Slug: project},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			owner := executiondelivery.InitiatingUser(ctx)
			if owner == "" {
				return nil, apierror.UserPrincipalRequired()
			}
			spec, err := loadPipelineFromRawSpec("pipeline.pipeline.json", args.Body)
			if err != nil {
				return nil, err
			}
			if err := chargeMCPOrganizationAbuseControl(ctx, org.String(), "pipeline.git"); err != nil {
				return nil, err
			}
			result, err := executor.QueueCreation(ctx, org, project, owner, reqctx.AuditActor(ctx), spec)
			if err != nil {
				return nil, err
			}
			return mcpPipelineCreationReceipt{
				CreationSlug: result.Slug, ProjectSlug: result.Project, PipelineSlug: result.Pipeline,
				Status: api.PipelineCreationProposalStatus(result.Status),
			}, nil
		},
	}, nil
}

func (s *server) prepareMCPGetPipelineCreationProposal(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[struct{}, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return path.read("pipeline_creations", path.Creation, func(ctx context.Context, org slug.Slug) (any, error) {
		owner := executiondelivery.InitiatingUser(ctx)
		if owner == "" {
			return nil, apierror.UserPrincipalRequired()
		}
		return s.getPipelineCreationProposal(ctx, org, path.Project, owner, path.Creation)
	}), nil
}

func (s *server) prepareMCPListPipelineVersions(raw json.RawMessage) (MCPInvocation, error) {
	type query struct {
		api.ListPipelineVersionsParams
		Limit *mcpPageLimit `json:"limit"`
	}
	args, err := parseMCPPipelineArgs[struct{}, query](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	args.Query.ListPipelineVersionsParams.Limit = (*api.LimitParam)(args.Query.Limit)
	path := args.Path
	return path.read("pipelines", path.Pipeline, func(ctx context.Context, org slug.Slug) (any, error) {
		return s.listPipelineVersions(ctx, org, path.Project, path.Pipeline, args.Query.ListPipelineVersionsParams)
	}), nil
}

func (s *server) prepareMCPGetPipelineVersion(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[struct{}, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return path.read("pipelines", path.Pipeline, func(ctx context.Context, org slug.Slug) (any, error) {
		return s.getPipelineVersion(ctx, org, path.Project, path.Pipeline, path.SpecHash)
	}), nil
}

func (s *server) prepareMCPListPipelineDeployments(raw json.RawMessage) (MCPInvocation, error) {
	type query struct {
		api.ListPipelineDeploymentsParams
		Limit *mcpPageLimit `json:"limit"`
	}
	args, err := parseMCPPipelineArgs[struct{}, query](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	args.Query.ListPipelineDeploymentsParams.Limit = (*api.LimitParam)(args.Query.Limit)
	path := args.Path
	return path.read("project_environments", "", func(ctx context.Context, org slug.Slug) (any, error) {
		return s.listPipelineDeployments(ctx, org, path.Project, path.Environment, args.Query.ListPipelineDeploymentsParams)
	}), nil
}

func (s *server) prepareMCPGetPipelineDeployment(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[struct{}, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return path.read("deployment_targets", path.Pipeline, func(ctx context.Context, org slug.Slug) (any, error) {
		return s.getPipelineDeployment(ctx, org, path.Project, path.Environment, path.Pipeline)
	}), nil
}

func (s *server) prepareMCPGetExecutionControl(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[struct{}, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return path.read("deployment_targets", path.Pipeline, func(ctx context.Context, org slug.Slug) (any, error) {
		return s.getExecutionControl(ctx, path.executionScope(org))
	}), nil
}

func (s *server) prepareMCPSetExecutionControl(raw json.RawMessage) (MCPInvocation, error) {
	type body struct {
		ExpectedRevision mcpInteger `json:"expected_revision"`
		Paused           bool       `json:"paused"`
	}
	args, err := parseMCPPipelineArgs[body, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	invocation := path.read("deployment_targets", path.Pipeline, func(ctx context.Context, org slug.Slug) (any, error) {
		return s.setExecutionControl(ctx, path.executionScope(org), int64(args.Body.ExpectedRevision), args.Body.Paused, reqctx.AuditActor(ctx))
	})
	invocation.CheckWriteAdmission = true
	invocation.AdditionalChecks = []MCPAdditionalCheck{{Target: invocation.Target, Action: model.Update}}
	return invocation, nil
}

func (s *server) prepareMCPGetCompiledPlan(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[struct{}, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return path.read("pipelines", path.Pipeline, func(ctx context.Context, org slug.Slug) (any, error) {
		return s.getPipelineCompiledPlan(ctx, org, path.Project, path.Pipeline, path.Digest)
	}), nil
}

type mcpCompilationReceipt struct {
	Digest   string `json:"digest"`
	SpecHash string `json:"spec_hash"`
}

func (s *server) prepareMCPCompilePipelineVersion(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[json.RawMessage, api.CompilePipelineVersionParams](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	invocation := path.read("pipelines", path.Pipeline, func(ctx context.Context, org slug.Slug) (any, error) {
		compiled, err := s.compilePipelineVersion(ctx, org, path.Project, path.Pipeline, path.SpecHash, args.Query, args.Body)
		return mcpCompilationReceipt{Digest: compiled.Digest, SpecHash: compiled.SpecHash}, err
	})
	invocation.Action = model.Update
	invocation.AdditionalChecks = []MCPAdditionalCheck{{Target: invocation.Target, Action: model.Read}}
	return invocation, nil
}

func (s *server) prepareMCPGetSuccessfulRunRecency(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[struct{}, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return path.read("deployed_pipelines", path.Pipeline, func(ctx context.Context, org slug.Slug) (any, error) {
		return s.getSuccessfulRunRecency(ctx, org, path.Project, path.Environment, path.Pipeline)
	}), nil
}

func (s *server) prepareMCPUpdateSuccessfulRunRecency(raw json.RawMessage) (MCPInvocation, error) {
	type body struct {
		ExpectedRevision  mcpInteger `json:"expected_revision"`
		MaximumAgeSeconds mcpInteger `json:"maximum_age_seconds"`
		Enabled           bool       `json:"enabled"`
	}
	args, err := parseMCPPipelineArgs[body, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	invocation := path.read("deployed_pipelines", path.Pipeline, func(ctx context.Context, org slug.Slug) (any, error) {
		return s.updateSuccessfulRunRecency(ctx, org, path.Project, path.Environment, path.Pipeline, api.SuccessfulRunRecencyUpdate{
			ExpectedRevision: int64(args.Body.ExpectedRevision), MaximumAgeSeconds: int64(args.Body.MaximumAgeSeconds), Enabled: args.Body.Enabled,
		})
	})
	invocation.Action = model.Update
	return invocation, nil
}

func (s *server) prepareMCPOperationalCapabilities(_ json.RawMessage) (MCPInvocation, error) {
	return (mcpPipelinePath{}).read("", "", func(context.Context, slug.Slug) (any, error) {
		return pipelineOperationalCapabilities(), nil
	}), nil
}

func (s *server) prepareMCPFormatPipelineSpec(raw json.RawMessage) (MCPInvocation, error) {
	var args mcpPipelineArgs[api.PipelineSpecFormatRequest, struct{}]
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	invocation := (mcpPipelinePath{}).read("", "", func(ctx context.Context, _ slug.Slug) (any, error) {
		return formatPipelineSpec(ctx, args.Body)
	})
	invocation.CheckWriteAdmission = true
	return invocation, nil
}

type mcpPipelineDraftSaveReceipt struct {
	PipelineSlug  string `json:"pipeline_slug"`
	DraftSpecHash string `json:"draft_spec_hash"`
}

func (s *server) prepareMCPSavePipelineDraft(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[json.RawMessage, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	var body struct {
		ExpectedSpecHash *string `json:"expected_spec_hash"`
	}
	if err := json.Unmarshal(args.Body, &body); err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	invocation := path.read("pipelines", path.Pipeline, func(ctx context.Context, org slug.Slug) (any, error) {
		owner := executiondelivery.InitiatingUser(ctx)
		if owner == "" {
			return nil, apierror.UserPrincipalRequired()
		}
		draft, err := s.savePipelineDraft(ctx, org, path.Project, path.Pipeline, owner, reqctx.AuditActor(ctx), args.Body, body.ExpectedSpecHash)
		if err != nil {
			return nil, err
		}
		return mcpPipelineDraftSaveReceipt{PipelineSlug: draft.PipelineSlug.String(), DraftSpecHash: draft.DraftSpecHash}, nil
	})
	invocation.Action = model.Update
	return invocation, nil
}
