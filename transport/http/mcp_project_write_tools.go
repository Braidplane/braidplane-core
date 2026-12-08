package http

import (
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

func (s *server) prepareMCPCreateProject(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Body api.NewProject `json:"body"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Create, Resource: model.ResourceProjects,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			if err := s.admissionService.CheckProjectAdmission(ctx, org); err != nil {
				return nil, err
			}
			return s.createProject(ctx, org, args.Body)
		},
	}, nil
}

func (s *server) prepareMCPUpdateProject(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[api.UpdateProject, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	project := args.Path.Project
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceProjects,
		Target: model.AuthorizationTarget{Kind: "projects", ProjectSlug: project, Slug: project},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.updateProject(ctx, org, project, args.Body)
		},
	}, nil
}

func (s *server) prepareMCPDeleteProject(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[struct{}, api.DeleteProjectParams](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	project := args.Path.Project
	return MCPInvocation{
		Action: model.Delete, Resource: model.ResourceProjects,
		Target: model.AuthorizationTarget{Kind: "projects", ProjectSlug: project, Slug: project},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			options := model.DeleteProjectOptions{CleanupRemote: args.Query.CleanupRemote != nil && *args.Query.CleanupRemote}
			if options.CleanupRemote {
				var err error
				ctx, err = s.authorizeDelegatedProjectGitCleanup(ctx, org, project)
				if err != nil {
					return nil, err
				}
				if err := chargeMCPOrganizationAbuseControl(ctx, org.String(), "pipeline.git"); err != nil {
					return nil, err
				}
			}
			return struct{}{}, s.projectsService.DeleteProject(ctx, org, project, options, reqctx.AuditActor(ctx))
		},
	}, nil
}
