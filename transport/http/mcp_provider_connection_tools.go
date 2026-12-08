package http

import (
	"context"
	"encoding/json"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
)

func (s *server) prepareMCPGetOrganizationGitHubAppConnection(_ json.RawMessage) (MCPInvocation, error) {
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceOrganizations,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			connection, err := s.readOrganizationGitHubAppConnection(ctx, org)
			if err != nil || connection != nil {
				return connection, err
			}
			return struct{}{}, nil
		},
	}, nil
}

func (s *server) prepareMCPDisconnectOrganizationGitHubAppConnection(_ json.RawMessage) (MCPInvocation, error) {
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceOrganizations,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return struct{}{}, s.githubAppService.Disconnect(ctx, org, reqctx.AuditActor(ctx))
		},
	}, nil
}

func (s *server) prepareMCPGetOrganizationGitLabConnection(_ json.RawMessage) (MCPInvocation, error) {
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceOrganizations,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			connection, err := s.readOrganizationGitLabConnection(ctx, org)
			if xerror.Is(err, credentialssvc.ErrCredentialNotFound) {
				return struct{}{}, nil
			}
			return connection, err
		},
	}, nil
}

func (s *server) prepareMCPDisconnectOrganizationGitLabConnection(_ json.RawMessage) (MCPInvocation, error) {
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceOrganizations,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			if err := chargeMCPOrganizationAbuseControl(ctx, org.String(), "credential.mutation"); err != nil {
				return nil, err
			}
			return s.disconnectOrganizationGitLabConnection(ctx, org, reqctx.AuditActor(ctx))
		},
	}, nil
}

func (s *server) mcpGitLabRepositoryDiscoveryAvailable() bool {
	capability, ok := s.credentialsService.(interface{ GitLabRepositoryDiscoveryAvailable() bool })
	return ok && capability.GitLabRepositoryDiscoveryAvailable()
}

func (s *server) mcpOrganizationGitLabRefreshAvailable() bool {
	return s.admissionService != nil && s.mcpGitLabRepositoryDiscoveryAvailable()
}

func (s *server) prepareMCPRefreshOrganizationGitLabConnection(_ json.RawMessage) (MCPInvocation, error) {
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceOrganizations,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			if err := chargeMCPOrganizationAbuseControl(ctx, org.String(), "credential.mutation"); err != nil {
				return nil, err
			}
			return s.refreshOrganizationGitLabConnection(ctx, org, reqctx.AuditActor(ctx))
		},
	}, nil
}

func (s *server) prepareMCPListOrganizationGitLabRepositories(_ json.RawMessage) (MCPInvocation, error) {
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceDataSources,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.listOrganizationGitLabRepositories(ctx, org)
		},
	}, nil
}
