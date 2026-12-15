package http

import (
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
)

func (s *server) prepareMCPGetSnowflakeOnboarding(raw json.RawMessage) (MCPInvocation, error) {
	target, err := mcpDataSourceTarget(raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceDataSources, Target: target,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.getSnowflakeOnboarding(ctx, org, target.Slug)
		},
	}, nil
}

func (s *server) prepareMCPStoredDataSourceConnectionTest(raw json.RawMessage) (MCPInvocation, error) {
	target, err := mcpDataSourceTarget(raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceDataSources, Target: target,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.dataSourceConnectionTestReview(ctx, org, target.Slug)
		},
	}, nil
}

func (s *server) prepareMCPDataSourceProviderGrantRevocation(raw json.RawMessage) (MCPInvocation, error) {
	target, err := mcpDataSourceTarget(raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceDataSources, Target: target,
		skipWriteAdmission: true,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			review, _, err := s.providerGrantRevocationReview(ctx, org, target.Slug, false)
			return review, err
		},
	}, nil
}

func (s *server) mcpDataSourceGrantRefreshAvailable() bool {
	return s.delegatedDataSourceGrantRefreshAvailable(model.DataSourceTypeGitlab) ||
		s.delegatedDataSourceGrantRefreshAvailable(model.DataSourceTypeHubSpot) ||
		s.delegatedDataSourceGrantRefreshAvailable(model.DataSourceTypeGoogleWorkspace) ||
		s.delegatedDataSourceGrantRefreshAvailable(model.DataSourceTypeBigQuery) ||
		s.delegatedDataSourceGrantRefreshAvailable(model.DataSourceTypeStripe) ||
		s.delegatedDataSourceGrantRefreshAvailable(model.DataSourceTypeHTTP)
}

func (s *server) delegatedDataSourceGrantRefreshAvailable(kind model.DataSourceType) bool {
	if s.datasourcesService == nil || s.admissionService == nil || s.connectorRegistry == nil {
		return false
	}
	switch kind {
	case model.DataSourceTypeGitlab:
		return s.connectorRegistry.Availability(kind, "").Code == connector.Available && s.mcpGitLabRepositoryDiscoveryAvailable()
	case model.DataSourceTypeHubSpot:
		capability, ok := s.credentialsService.(interface{ DelegatedHubSpotGrantRefreshAvailable() bool })
		return ok && capability.DelegatedHubSpotGrantRefreshAvailable() && s.connectorRegistry.Availability(kind, "").Code == connector.Available
	case model.DataSourceTypeBigQuery, model.DataSourceTypeGoogleWorkspace:
		capability, ok := s.credentialsService.(interface {
			DelegatedGoogleGrantRefreshAvailable(model.DataSourceType) bool
		})
		return ok && capability.DelegatedGoogleGrantRefreshAvailable(kind) && s.connectorRegistry.Availability(kind, connector.MethodOAuth).Code == connector.Available
	case model.DataSourceTypeHTTP:
		return s.credentialsService != nil && s.connectorRegistry.Availability(kind, "").Code == connector.Available
	case model.DataSourceTypeStripe:
		return s.connectorRegistry.Availability(kind, connector.MethodOAuth).Code == connector.Available &&
			(s.delegatedStripeGrantRefreshAvailable("stripe_test") || s.delegatedStripeGrantRefreshAvailable("stripe_live"))
	default:
		return false
	}
}

func (s *server) delegatedStripeGrantRefreshAvailable(provider string) bool {
	capability, ok := s.credentialsService.(interface{ DelegatedStripeGrantRefreshAvailable(string) bool })
	return ok && capability.DelegatedStripeGrantRefreshAvailable(provider)
}

func (s *server) prepareMCPRefreshDataSourceProviderGrant(raw json.RawMessage) (MCPInvocation, error) {
	target, err := mcpDataSourceTarget(raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceDataSources, Target: target,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			source, err := s.datasourcesService.FindBySlug(ctx, org, target.Slug)
			if err != nil {
				return nil, err
			}
			if err := s.requireDelegatedDataSourceGrantRefresh(ctx, source); err != nil {
				return nil, err
			}
			if err := chargeMCPOrganizationAbuseControl(ctx, org.String(), "credential.mutation"); err != nil {
				return nil, err
			}
			return s.refreshDataSourceProviderGrant(ctx, org, target.Slug, source, reqctx.AuditActor(ctx))
		},
	}, nil
}

func (s *server) prepareMCPArchiveDataSource(raw json.RawMessage) (MCPInvocation, error) {
	target, err := mcpDataSourceTarget(raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Delete, Resource: model.ResourceDataSources, Target: target,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return struct{}{}, s.datasourcesService.Delete(ctx, org, target.Slug, reqctx.AuditActor(ctx))
		},
	}, nil
}

func (s *server) prepareMCPRestoreDataSource(raw json.RawMessage) (MCPInvocation, error) {
	target, err := mcpDataSourceTarget(raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Restore, Resource: model.ResourceDataSources, Target: target,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return struct{}{}, s.restoreDataSource(ctx, org, target.Slug, reqctx.AuditActor(ctx))
		},
	}, nil
}

func delegatedDataSourceUpdateToolSchema(raw json.RawMessage) (json.RawMessage, error) {
	var schema map[string]json.RawMessage
	if err := json.Unmarshal(raw, &schema); err != nil {
		return nil, err
	}
	schema["allOf"] = json.RawMessage(`[{"properties":{"body":{"properties":{"read_only":{"const":true},"is_active":{"const":false}}}}}]`)
	return json.Marshal(schema)
}

type dataSourceUpdateReceipt struct {
	DataSourceSlug slug.Slug `json:"data_source_slug"`
	Name           string    `json:"name"`
	ReadOnly       bool      `json:"read_only"`
	IsActive       *bool     `json:"is_active,omitempty"`
}

func (s *server) prepareMCPUpdateDataSource(raw json.RawMessage) (MCPInvocation, error) {
	target, err := mcpDataSourceTarget(raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	var args struct {
		Body api.UpdateDataSourceRequest `json:"body"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceDataSources, Target: target,
		AdditionalChecks: []MCPAdditionalCheck{{Action: model.Read, Target: target}},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			updated, err := s.updateLocalDataSource(ctx, org, target.Slug, args.Body, nil)
			if err != nil {
				return nil, err
			}
			receipt := dataSourceUpdateReceipt{DataSourceSlug: updated.Slug, Name: updated.Name, ReadOnly: updated.ReadOnly}
			if args.Body.IsActive != nil {
				receipt.IsActive = &updated.IsActive
			}
			return receipt, nil
		},
	}, nil
}

func (s *server) prepareMCPListDataSourceProviderRepositories(raw json.RawMessage) (MCPInvocation, error) {
	target, err := mcpDataSourceTarget(raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceDataSources, Target: target,
		// The REST GET checks update permission to list repositories for repository selection.
		skipWriteAdmission: true,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			if err := chargeMCPOrganizationAbuseControl(ctx, org.String(), "connector.remote_metadata"); err != nil {
				return nil, err
			}
			response, err := s.listDataSourceProviderRepositories(ctx, org, target.Slug)
			if xerror.Is(err, credentialssvc.ErrProviderNotConfigured) {
				return nil, connector.ErrConnectorUnavailable
			}
			return response, err
		},
	}, nil
}

func (s *server) prepareMCPGetDataSource(raw json.RawMessage) (MCPInvocation, error) {
	target, err := mcpDataSourceTarget(raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceDataSources, Target: target,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			response, err := s.getDataSource(ctx, org, target.Slug)
			if err != nil {
				return nil, err
			}
			return boundedMCPDataSource(response)
		},
	}, nil
}

func boundedMCPDataSource(response api.DataSource) (any, error) {
	encoded, err := json.Marshal(response)
	if err != nil {
		return nil, err
	}
	mappingFailed := response.SchemaDiagnostic != nil && response.SchemaDiagnostic.Code == "SCHEMA_RESPONSE_MAPPING_FAILED"
	if !mappingFailed && len(encoded) <= mcpMaxToolResultBytes {
		return json.RawMessage(encoded), nil
	}
	kind := model.DataSourceType(response.Type)
	if response.ConnectorId != nil {
		kind = model.DataSourceType(*response.ConnectorId)
	}
	response.Schema, err = emptySchemaResponseForDataSourceType(kind)
	if !mappingFailed {
		response.SchemaIncluded = new(false)
	}
	return response, err
}

func (s *server) prepareMCPListDataSources(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Query struct {
			api.ListDataSourcesParams
			Limit *mcpPageLimit `json:"limit"`
		} `json:"query"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	args.Query.ListDataSourcesParams.Limit = (*api.LimitParam)(args.Query.Limit)
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceDataSources,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.listDataSources(ctx, org, args.Query.ListDataSourcesParams)
		},
	}, nil
}

func (s *server) prepareMCPCachedDataSourceSchema(raw json.RawMessage) (MCPInvocation, error) {
	target, err := mcpDataSourceTarget(raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceDataSources, Target: target,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.cachedDataSourceSchema(ctx, org, target.Slug)
		},
	}, nil
}

func (s *server) prepareMCPRefreshDataSourceSchema(raw json.RawMessage) (MCPInvocation, error) {
	target, err := mcpDataSourceTarget(raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceDataSources, Target: target,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			if err := chargeMCPOrganizationAbuseControl(ctx, org.String(), "connector.schema_import"); err != nil {
				return nil, err
			}
			return s.refreshDataSourceSchema(ctx, org, target.Slug, reqctx.AuditActor(ctx))
		},
	}, nil
}

func mcpDataSourceTarget(raw json.RawMessage) (model.AuthorizationTarget, error) {
	var args struct {
		Path struct {
			Source api.DataSourceSlugParam `json:"ds_slug"`
		} `json:"path"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return model.AuthorizationTarget{}, err
	}
	source, err := slug.New(args.Path.Source)
	return model.AuthorizationTarget{Kind: "datasources", Slug: source}, err
}

func (s *server) isolatedGitReadsAvailable() bool {
	worker, ok := s.datasourcesService.(datasourcessvc.DelegatedGitBranchListing)
	return ok && worker.SupportsDelegatedGitBranchListing() && s.connectorRegistry != nil
}

func (s *server) mcpGitBranchListingAvailable() bool {
	if !s.isolatedGitReadsAvailable() {
		return false
	}
	return s.connectorRegistry.Availability(model.DataSourceTypeGit, "").Code == connector.Available ||
		s.connectorRegistry.Availability(model.DataSourceTypeGithub, "").Code == connector.Available ||
		s.connectorRegistry.Availability(model.DataSourceTypeGitlab, "").Code == connector.Available
}

func (s *server) prepareMCPListDataSourceBranches(raw json.RawMessage) (MCPInvocation, error) {
	target, err := mcpDataSourceTarget(raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceDataSources, Target: target,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			if err := chargeMCPOrganizationAbuseControl(ctx, org.String(), "connector.remote_metadata"); err != nil {
				return nil, err
			}
			return s.listDataSourceBranches(ctx, org, target.Slug)
		},
	}, nil
}

func (s *server) mcpProviderRepositorySelectionAvailable() bool {
	if !s.isolatedGitReadsAvailable() || s.admissionService == nil {
		return false
	}
	return (s.githubAppService != nil && s.connectorRegistry.Availability(model.DataSourceTypeGithub, "").Code == connector.Available) ||
		(s.mcpGitLabRepositoryDiscoveryAvailable() && s.connectorRegistry.Availability(model.DataSourceTypeGitlab, "").Code == connector.Available)
}

func (s *server) prepareMCPSelectDataSourceProviderRepository(raw json.RawMessage) (MCPInvocation, error) {
	target, err := mcpDataSourceTarget(raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	var args struct {
		Body api.SelectProviderRepositoryRequest `json:"body"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceDataSources, Target: target,
		AdditionalChecks: []MCPAdditionalCheck{{Action: model.Read, Target: target}},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			if err := chargeMCPOrganizationAbuseControl(ctx, org.String(), "connector.connection_test"); err != nil {
				return nil, err
			}
			response, err := s.selectDataSourceProviderRepository(ctx, org, target.Slug, args.Body.RepositoryId, reqctx.AuditActor(ctx))
			if err != nil {
				return nil, err
			}
			return boundedMCPDataSource(response)
		},
	}, nil
}

func (s *server) mcpGitLabConnectionAttachmentAvailable() bool {
	return s.isolatedGitReadsAvailable() && s.admissionService != nil && s.mcpGitLabRepositoryDiscoveryAvailable() &&
		s.connectorRegistry.Availability(model.DataSourceTypeGitlab, "").Code == connector.Available
}

func (s *server) prepareMCPAttachDataSourceOrganizationGitLabConnection(raw json.RawMessage) (MCPInvocation, error) {
	target, err := mcpDataSourceTarget(raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceDataSources, Target: target,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			if err := chargeMCPOrganizationAbuseControl(ctx, org.String(), "credential.mutation"); err != nil {
				return nil, err
			}
			return struct{}{}, s.datasourcesService.AttachOrganizationGitLabConnection(ctx, org, target.Slug, reqctx.AuditActor(ctx))
		},
	}, nil
}
