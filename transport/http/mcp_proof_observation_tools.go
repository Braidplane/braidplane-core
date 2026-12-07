package http

import (
	"context"
	"encoding/json"
	"fmt"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/executiondelivery"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/proofreceiptsvc"
)

type mcpProofObservationPath struct {
	Project     slug.Slug `json:"project_slug"`
	Environment slug.Slug `json:"environment_slug"`
	Observation slug.Slug `json:"observation_slug"`
	Receipt     slug.Slug `json:"receipt_slug"`
}

type mcpProofArgs[Query, Body any] struct {
	Path  mcpProofObservationPath `json:"path"`
	Query Query                   `json:"query"`
	Body  Body                    `json:"body"`
}

func parseMCPProofArgs[Query, Body any](raw json.RawMessage) (mcpProofArgs[Query, Body], error) {
	var args mcpProofArgs[Query, Body]
	if err := json.Unmarshal(raw, &args); err != nil {
		return args, err
	}
	for _, value := range []slug.Slug{args.Path.Project, args.Path.Environment} {
		if _, err := slug.New(value.String()); err != nil {
			return args, err
		}
	}
	for _, value := range []slug.Slug{args.Path.Observation, args.Path.Receipt} {
		if value != "" {
			if _, err := slug.New(value.String()); err != nil {
				return args, err
			}
		}
	}
	return args, nil
}

func (path mcpProofObservationPath) proofScope(org slug.Slug) proofreceiptsvc.ObservationScope {
	return proofreceiptsvc.ObservationScope{Organization: org, Project: path.Project, Environment: path.Environment}
}

func (s *server) mcpProofOperation(path mcpProofObservationPath, action model.Action, resource model.Resource, kind string, selected slug.Slug, execute func(context.Context, slug.Slug) (any, error)) MCPInvocation {
	invocation := MCPInvocation{
		Action: action, Resource: resource,
		Target:  model.AuthorizationTarget{Kind: kind, ProjectSlug: path.Project, EnvironmentSlug: path.Environment, Slug: selected},
		Execute: execute,
	}
	invocation.auditDenied = func(ctx context.Context, input authorization.Input) {
		actor := model.UserEventActor(input.UserSlug)
		if input.APIKeySlug != "" {
			actor = model.APIKeyEventActor(input.APIKeySlug)
		}
		s.auditObservationAccessRejection(ctx, path.proofScope(*input.OrgSlug), actor, input.Action, input.Resource)
	}
	return invocation
}

func (s *server) prepareMCPGetProofObservationPolicy(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPProofArgs[struct{}, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return s.mcpProofOperation(path, model.Read, model.ResourceEnvironments, "project_environments", "", func(ctx context.Context, org slug.Slug) (any, error) {
		return s.getProofObservationPolicy(ctx, path.proofScope(org), executiondelivery.InitiatingUser(ctx))
	}), nil
}

func (s *server) prepareMCPSetProofObservationPolicy(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPProofArgs[struct{}, api.ProofObservationPolicyInput](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return s.mcpProofOperation(path, model.Update, model.ResourceEnvironments, "project_environments", "", func(ctx context.Context, org slug.Slug) (any, error) {
		return s.setProofObservationPolicy(ctx, path.proofScope(org), executiondelivery.InitiatingUser(ctx), args.Body)
	}), nil
}

func (s *server) prepareMCPPreviewProofObservation(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPProofArgs[struct{}, api.ProofObservationPreviewInput](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	invocation := s.mcpProofOperation(path, model.Execute, model.ResourcePipelines, "project_environments", "", func(ctx context.Context, org slug.Slug) (any, error) {
		ctx = authorization.WithPipelineInputAuthorization(ctx, s.authorizationService, "prepareProofObservation")
		preview, err := s.prepareProofObservation(ctx, path.proofScope(org), executiondelivery.InitiatingUser(ctx), args.Body)
		if err != nil {
			return nil, err
		}
		return preview.ProofObservationPreviewMetadata, nil
	})
	invocation.AdditionalChecks = []MCPAdditionalCheck{
		{Action: model.Read, Target: invocation.Target, SkipWriteAdmission: true},
		{Action: model.Read, Resource: model.ResourceDataSources, SkipWriteAdmission: true},
	}
	return invocation, nil
}

func (s *server) prepareMCPGetProofObservation(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPProofArgs[struct{}, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return s.mcpProofOperation(path, model.Read, model.ResourcePipelines, "proof_observations", path.Observation, func(ctx context.Context, org slug.Slug) (any, error) {
		return s.getProofObservation(ctx, path.proofScope(org), executiondelivery.InitiatingUser(ctx), path.Observation)
	}), nil
}

func (s *server) prepareMCPCancelProofObservation(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPProofArgs[struct{}, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return s.mcpProofOperation(path, model.Execute, model.ResourcePipelines, "proof_observations", path.Observation, func(ctx context.Context, org slug.Slug) (any, error) {
		return s.cancelProofObservation(ctx, path.proofScope(org), executiondelivery.InitiatingUser(ctx), path.Observation)
	}), nil
}

func (s *server) prepareMCPListProofReceipts(raw json.RawMessage) (MCPInvocation, error) {
	type query struct {
		api.ListProofReceiptsParams
		Limit *mcpPageLimit `json:"limit"`
	}
	args, err := parseMCPProofArgs[query, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	args.Query.ListProofReceiptsParams.Limit = (*api.LimitParam)(args.Query.Limit)
	path := args.Path
	invocation := s.mcpProofOperation(path, model.Read, model.ResourcePipelines, "project_environments", "", func(ctx context.Context, org slug.Slug) (any, error) {
		return s.listProofReceipts(ctx, path.proofScope(org), reqctx.AuditActor(ctx), args.Query.ListProofReceiptsParams)
	})
	invocation.AdditionalChecks = []MCPAdditionalCheck{{Resource: model.ResourceDataSources}}
	return invocation, nil
}

func (s *server) prepareMCPGetProofReceipt(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPProofArgs[struct{}, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return s.mcpProofOperation(path, model.Read, model.ResourcePipelines, "proof_receipts", path.Receipt, func(ctx context.Context, org slug.Slug) (any, error) {
		input, err := mcpAuthorizedInput(ctx)
		if err != nil {
			return nil, err
		}
		return s.getProofReceipt(ctx, path.proofScope(org), reqctx.AuditActor(ctx), path.Receipt, func(ctx context.Context, target model.AuthorizationTarget, id int64) error {
			input.Resource, input.Target = model.ResourceDataSources, target
			input.ExpectedTargetID = fmt.Sprintf("%s:%d", target.Kind, id)
			_, err := s.authorizeRequest(ctx, input, false)
			return err
		})
	}), nil
}

func (s *server) prepareMCPCompileOperationalProofReceipt(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPProofArgs[struct{}, api.CompileOperationalProofReceiptInput](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	invocation := s.mcpProofOperation(path, model.Execute, model.ResourcePipelines, "project_environments", "", func(ctx context.Context, org slug.Slug) (any, error) {
		return s.compileOperationalProofReceipt(ctx, path.proofScope(org), executiondelivery.InitiatingUser(ctx), args.Body)
	})
	invocation.AdditionalChecks = []MCPAdditionalCheck{
		{Action: model.Read, Target: invocation.Target, SkipWriteAdmission: true},
		{Action: model.Read, Resource: model.ResourceDataSources, SkipWriteAdmission: true},
	}
	return invocation, nil
}

func (s *server) prepareMCPCompileObservedProofReceipt(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPProofArgs[struct{}, api.CompileObservedProofReceiptInput](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	invocation := s.mcpProofOperation(path, model.Execute, model.ResourcePipelines, "project_environments", "", func(ctx context.Context, org slug.Slug) (any, error) {
		return s.compileObservedProofReceipt(ctx, path.proofScope(org), executiondelivery.InitiatingUser(ctx), args.Body)
	})
	invocation.AdditionalChecks = []MCPAdditionalCheck{
		{Action: model.Read, Target: invocation.Target},
		{Action: model.Read, Resource: model.ResourceDataSources},
	}
	return invocation, nil
}
