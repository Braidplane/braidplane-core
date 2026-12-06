package http

import (
	"context"
	"encoding/json"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/executiondelivery"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/proofreceiptsvc"
)

type mcpProofObservationPath struct {
	Project     slug.Slug `json:"project_slug"`
	Environment slug.Slug `json:"environment_slug"`
	Observation slug.Slug `json:"observation_slug"`
}

func parseMCPProofObservationPath(raw json.RawMessage) (mcpProofObservationPath, error) {
	var args struct {
		Path mcpProofObservationPath `json:"path"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return args.Path, err
	}
	for _, value := range []slug.Slug{args.Path.Project, args.Path.Environment} {
		if _, err := slug.New(value.String()); err != nil {
			return args.Path, err
		}
	}
	if args.Path.Observation != "" {
		if _, err := slug.New(args.Path.Observation.String()); err != nil {
			return args.Path, err
		}
	}
	return args.Path, nil
}

func (path mcpProofObservationPath) proofScope(org slug.Slug) proofreceiptsvc.ObservationScope {
	return proofreceiptsvc.ObservationScope{Organization: org, Project: path.Project, Environment: path.Environment}
}

func (s *server) mcpProofRead(path mcpProofObservationPath, resource model.Resource, kind string, selected slug.Slug, execute func(context.Context, slug.Slug) (any, error)) MCPInvocation {
	invocation := MCPInvocation{
		Action: model.Read, Resource: resource,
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
	path, err := parseMCPProofObservationPath(raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	return s.mcpProofRead(path, model.ResourceEnvironments, "project_environments", "", func(ctx context.Context, org slug.Slug) (any, error) {
		return s.getProofObservationPolicy(ctx, path.proofScope(org), executiondelivery.InitiatingUser(ctx))
	}), nil
}

func (s *server) prepareMCPGetProofObservation(raw json.RawMessage) (MCPInvocation, error) {
	path, err := parseMCPProofObservationPath(raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	return s.mcpProofRead(path, model.ResourcePipelines, "proof_observations", path.Observation, func(ctx context.Context, org slug.Slug) (any, error) {
		return s.getProofObservation(ctx, path.proofScope(org), executiondelivery.InitiatingUser(ctx), path.Observation)
	}), nil
}
