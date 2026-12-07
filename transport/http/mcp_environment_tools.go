package http

import (
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

type mcpEnvironmentPath struct {
	Project     api.ProjectSlugParam     `json:"project_slug"`
	Environment api.EnvironmentSlugParam `json:"environment_slug"`
}

func (s *server) prepareMCPGetEnvironment(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path mcpEnvironmentPath `json:"path"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	env, err := slug.New(args.Path.Environment)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceEnvironments,
		Target: model.AuthorizationTarget{Kind: "environments", Slug: env, EnvironmentSlug: env},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.getEnvironment(ctx, org, env)
		},
	}, nil
}

func (s *server) prepareMCPListEnvironments(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Query struct {
			api.ListEnvironmentsParams
			Limit *mcpPageLimit `json:"limit"`
		} `json:"query"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	args.Query.ListEnvironmentsParams.Limit = (*api.LimitParam)(args.Query.Limit)
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceEnvironments,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.listEnvironments(ctx, org, args.Query.ListEnvironmentsParams)
		},
	}, nil
}

func (s *server) prepareMCPListProjectEnvironments(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path  mcpEnvironmentPath `json:"path"`
		Query struct {
			api.ListProjectEnvironmentsParams
			Limit *mcpPageLimit `json:"limit"`
		} `json:"query"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	args.Query.ListProjectEnvironmentsParams.Limit = (*api.LimitParam)(args.Query.Limit)
	project, err := slug.New(args.Path.Project)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceEnvironments,
		Target: model.AuthorizationTarget{Kind: "projects", Slug: project, ProjectSlug: project},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.listProjectEnvironments(ctx, org, project, args.Query.ListProjectEnvironmentsParams)
		},
	}, nil
}

func (s *server) prepareMCPCreateEnvironment(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Body api.NewEnvironment `json:"body"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	input, err := newEnvironmentFromHTTP(args.Body)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Create, Resource: model.ResourceEnvironments,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.createEnvironment(ctx, org, input)
		},
	}, nil
}

func (s *server) prepareMCPUpdateEnvironment(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path mcpEnvironmentPath    `json:"path"`
		Body api.UpdateEnvironment `json:"body"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	env, err := slug.New(args.Path.Environment)
	if err != nil {
		return MCPInvocation{}, err
	}
	input, err := updateEnvironmentFromHTTP(args.Body)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceEnvironments,
		Target: model.AuthorizationTarget{Kind: "environments", Slug: env, EnvironmentSlug: env},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.updateEnvironment(ctx, org, env, input)
		},
	}, nil
}

func (s *server) prepareMCPDeleteEnvironment(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path  mcpEnvironmentPath          `json:"path"`
		Query api.DeleteEnvironmentParams `json:"query"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	env, err := slug.New(args.Path.Environment)
	if err != nil {
		return MCPInvocation{}, err
	}
	input, err := deleteEnvironmentFromHTTP(args.Query)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Delete, Resource: model.ResourceEnvironments,
		Target: model.AuthorizationTarget{Kind: "environments", Slug: env, EnvironmentSlug: env},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return struct{}{}, s.environmentsService.DeleteEnvironment(ctx, org, env, input, reqctx.AuditActor(ctx))
		},
	}, nil
}

func (s *server) prepareMCPEnableProjectEnvironment(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path mcpEnvironmentPath                  `json:"path"`
		Body api.EnableProjectEnvironmentRequest `json:"body"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	project, env, err := args.Path.projectAndEnvironment()
	if err != nil {
		return MCPInvocation{}, err
	}
	input, err := enableProjectEnvironmentFromHTTP(args.Body)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceEnvironments,
		Target: model.AuthorizationTarget{Kind: "projects", Slug: project},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.enableProjectEnvironment(ctx, org, project, env, input)
		},
	}, nil
}

func (s *server) prepareMCPDisableProjectEnvironment(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Path  mcpEnvironmentPath                  `json:"path"`
		Query api.DisableProjectEnvironmentParams `json:"query"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	project, env, err := args.Path.projectAndEnvironment()
	if err != nil {
		return MCPInvocation{}, err
	}
	var confirmation *slug.Slug
	if err := protectedConfirmationFromParam(args.Query.ProtectedEnvironmentConfirmation, &confirmation); err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Delete, Resource: model.ResourceEnvironments,
		Target: model.AuthorizationTarget{Kind: "project_environments", ProjectSlug: project, EnvironmentSlug: env},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return struct{}{}, s.disableProjectEnvironment(ctx, org, project, env, confirmation)
		},
	}, nil
}

func (path mcpEnvironmentPath) projectAndEnvironment() (slug.Slug, slug.Slug, error) {
	project, err := slug.New(path.Project)
	if err != nil {
		return "", "", err
	}
	env, err := slug.New(path.Environment)
	return project, env, err
}
