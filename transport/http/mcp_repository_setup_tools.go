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

func (s *server) prepareMCPRepositorySetupCreate(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[api.CreateProjectRepositoryRequest, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	request, err := projectRepositorySetupRequest(args.Body, false)
	if err != nil {
		return MCPInvocation{}, err
	}
	project := args.Path.Project
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceOrganizations,
		AdditionalChecks: []MCPAdditionalCheck{
			{Resource: model.ResourceProjects, Target: model.AuthorizationTarget{Kind: "projects", ProjectSlug: project, Slug: project}},
			{Action: model.Create, Resource: model.ResourceDataSources},
		},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			if err := chargeMCPOrganizationAbuseControl(ctx, org.String(), "pipeline.reconcile"); err != nil {
				return nil, err
			}
			return s.prepareProjectRepositorySetup(ctx, org, project, request, reqctx.AuditActor(ctx))
		},
	}, nil
}

func (s *server) prepareMCPGitLabRepositoryProvision(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPGitLabRepositorySetupStage(raw, s.provisionProjectGitLabRepositorySetup)
}

func (s *server) prepareMCPGitLabRepositorySetupSourceBinding(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPGitLabRepositorySetupStage(raw, s.bindProjectGitLabRepositorySetupSource)
}

func prepareMCPGitLabRepositorySetupStage(raw json.RawMessage, execute gitLabRepositorySetupStage) (MCPInvocation, error) {
	var args struct {
		Path struct {
			Project string `json:"project_slug"`
			Setup   string `json:"setup_slug"`
		} `json:"path"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	project, err := slug.New(args.Path.Project)
	if err != nil {
		return MCPInvocation{}, err
	}
	setup, err := slug.New(args.Path.Setup)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceProjects,
		Target:           model.AuthorizationTarget{Kind: "project_repository_setups", ProjectSlug: project, Slug: setup},
		AdditionalChecks: gitLabRepositorySetupStageChecks(project),
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			if err := chargeMCPOrganizationAbuseControl(ctx, org.String(), "pipeline.reconcile"); err != nil {
				return nil, err
			}
			input, err := mcpAuthorizedInput(ctx)
			if err != nil {
				return nil, err
			}
			return execute(ctx, org, project, setup, input, reqctx.AuditActor(ctx))
		},
	}, nil
}

func (s *server) prepareMCPRepositorySetupRead(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path struct {
			Project string `json:"project_slug"`
			Attempt string `json:"setup_slug"`
		} `json:"path"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	project, err := slug.New(args.Path.Project)
	if err != nil {
		return MCPInvocation{}, err
	}
	target := model.AuthorizationTarget{Kind: "projects", ProjectSlug: project, Slug: project}
	var attempt slug.Slug
	if args.Path.Attempt != "" {
		attempt, err = slug.New(args.Path.Attempt)
		if err != nil {
			return MCPInvocation{}, err
		}
		target.Kind, target.Slug = "project_repository_setups", attempt
	}
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceProjects, Target: target,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			setup, err := s.readProjectRepositorySetup(ctx, org, project, attempt)
			if err != nil || setup != nil {
				return setup, err
			}
			if attempt != "" {
				return nil, xerror.Unexpected().Detail("Missing retained repository setup")
			}
			return struct{}{}, nil
		},
	}, nil
}

func (s *server) prepareMCPRepositorySetupAbandon(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path struct {
			Project string `json:"project_slug"`
		} `json:"path"`
		Body api.AbandonProjectRepositorySetupRequest `json:"body"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	project, err := slug.New(args.Path.Project)
	if err != nil {
		return MCPInvocation{}, err
	}
	setup, err := slug.New(args.Body.SetupSlug)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceOrganizations,
		AdditionalChecks: []MCPAdditionalCheck{
			{Resource: model.ResourceProjects, Target: model.AuthorizationTarget{Kind: "projects", ProjectSlug: project, Slug: project}},
			{Resource: model.ResourceProjects, Purpose: "setup", Target: model.AuthorizationTarget{Kind: "project_repository_setups", ProjectSlug: project, Slug: setup}},
		},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			if err := chargeMCPOrganizationAbuseControl(ctx, org.String(), "pipeline.reconcile"); err != nil {
				return nil, err
			}
			return s.abandonProjectRepositorySetup(ctx, org, project, setup, bool(args.Body.PreserveResources), reqctx.AuditActor(ctx))
		},
	}, nil
}
