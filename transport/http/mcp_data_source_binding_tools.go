package http

import (
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

type mcpBindingPath struct {
	Project     slug.Slug `json:"project_slug"`
	Pipeline    slug.Slug `json:"pipeline_slug"`
	Environment slug.Slug `json:"environment_slug"`
	Ref         slug.Slug `json:"data_source_ref_slug"`
}

type mcpBindingArgs[Body, Query any] struct {
	Path  mcpBindingPath `json:"path"`
	Body  Body           `json:"body"`
	Query Query          `json:"query"`
}

func parseMCPBindingArgs[Body, Query any](raw json.RawMessage) (mcpBindingArgs[Body, Query], error) {
	var args mcpBindingArgs[Body, Query]
	if err := json.Unmarshal(raw, &args); err != nil {
		return args, err
	}
	path := args.Path
	if _, err := slug.New(path.Project.String()); err != nil {
		return args, err
	}
	for _, value := range []slug.Slug{path.Pipeline, path.Environment, path.Ref} {
		if value != "" {
			if _, err := slug.New(value.String()); err != nil {
				return args, err
			}
		}
	}
	return args, nil
}

func (path mcpBindingPath) invocation(action model.Action, execute func(context.Context, slug.Slug) (any, error)) MCPInvocation {
	return MCPInvocation{
		Action: action, Resource: model.ResourceDataSources, projectDataSourceBindings: true,
		Target:  dataSourceBindingTarget(path.Project, path.Pipeline, path.Environment, path.Ref, action == model.Update),
		Execute: execute,
	}
}

func (s *server) prepareMCPListDataSourceRefs(raw json.RawMessage) (MCPInvocation, error) {
	type query struct {
		api.ListDataSourceRefsParams
		Limit *mcpPageLimit `json:"limit"`
	}
	args, err := parseMCPBindingArgs[struct{}, query](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	args.Query.ListDataSourceRefsParams.Limit = (*api.LimitParam)(args.Query.Limit)
	return args.Path.invocation(model.Read, func(ctx context.Context, org slug.Slug) (any, error) {
		return s.listDataSourceRefs(ctx, org, args.Path.Project, args.Query.ListDataSourceRefsParams)
	}), nil
}

func (s *server) prepareMCPGetDataSourceRef(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPBindingArgs[struct{}, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return path.invocation(model.Read, func(ctx context.Context, org slug.Slug) (any, error) {
		ref, err := s.dataSourceRefsService.GetDataSourceRef(ctx, org, path.Project, path.Pipeline, path.Ref)
		if err != nil {
			return nil, err
		}
		return dataSourceRefToAPI(ref), nil
	}), nil
}

func (s *server) prepareMCPCreateDataSourceRef(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPBindingArgs[api.NewDataSourceRef, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	newRef, err := newDataSourceRefFromAPI(args.Body)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return path.invocation(model.Create, func(ctx context.Context, org slug.Slug) (any, error) {
		ref, err := s.dataSourceRefsService.CreateDataSourceRef(ctx, org, path.Project, path.Pipeline, newRef, reqctx.AuditActor(ctx))
		if err != nil {
			return nil, err
		}
		return dataSourceRefToAPI(ref), nil
	}), nil
}

func (s *server) prepareMCPUpdateDataSourceRef(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPBindingArgs[api.UpdateDataSourceRef, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	update, err := updateDataSourceRefFromAPI(args.Body)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return path.invocation(model.Update, func(ctx context.Context, org slug.Slug) (any, error) {
		ref, err := s.dataSourceRefsService.UpdateDataSourceRef(ctx, org, path.Project, path.Pipeline, path.Ref, update, reqctx.AuditActor(ctx))
		if err != nil {
			return nil, err
		}
		return dataSourceRefToAPI(ref), nil
	}), nil
}

func (s *server) prepareMCPDeleteDataSourceRef(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPBindingArgs[struct{}, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return path.invocation(model.Delete, func(ctx context.Context, org slug.Slug) (any, error) {
		return struct{}{}, s.dataSourceRefsService.DeleteDataSourceRef(ctx, org, path.Project, path.Pipeline, path.Ref, reqctx.AuditActor(ctx))
	}), nil
}

func (s *server) prepareMCPListDataSourceBindings(raw json.RawMessage) (MCPInvocation, error) {
	type query struct {
		api.ListDataSourceBindingsParams
		Limit *mcpPageLimit `json:"limit"`
	}
	args, err := parseMCPBindingArgs[struct{}, query](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	args.Query.ListDataSourceBindingsParams.Limit = (*api.LimitParam)(args.Query.Limit)
	path := args.Path
	return path.invocation(model.Read, func(ctx context.Context, org slug.Slug) (any, error) {
		return s.listDataSourceBindings(ctx, org, path.Project, path.Environment, args.Query.ListDataSourceBindingsParams)
	}), nil
}

func (s *server) prepareMCPGetDataSourceBinding(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPBindingArgs[struct{}, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return path.invocation(model.Read, func(ctx context.Context, org slug.Slug) (any, error) {
		binding, err := s.dataSourceRefsService.GetEnvironmentBinding(ctx, org, path.Project, path.Pipeline, path.Environment, path.Ref)
		if err != nil {
			return nil, err
		}
		return dataSourceBindingToAPI(binding), nil
	}), nil
}

func (s *server) prepareMCPUpsertDataSourceBinding(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPBindingArgs[api.UpsertDataSourceBinding, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	source, err := slug.New(args.Body.DataSourceSlug)
	if err != nil {
		return MCPInvocation{}, err
	}
	update := model.UpsertDataSourceBinding{DataSourceSlug: source}
	if err := protectedConfirmationFromNullableSlug(args.Body.ProtectedEnvironmentConfirmation, &update.ProtectedEnvironmentConfirmation); err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	invocation := path.invocation(model.Update, func(ctx context.Context, org slug.Slug) (any, error) {
		binding, err := s.dataSourceRefsService.UpsertEnvironmentBinding(ctx, org, path.Project, path.Pipeline, path.Environment, path.Ref, update, reqctx.AuditActor(ctx))
		if err != nil {
			return nil, err
		}
		return dataSourceBindingToAPI(binding), nil
	})
	invocation.CheckWriteAdmission = true
	invocation.AdditionalChecks = []MCPAdditionalCheck{{Action: model.Read, Target: model.AuthorizationTarget{Kind: "datasources", Slug: source}}}
	return invocation, nil
}

func (s *server) prepareMCPDeleteDataSourceBinding(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPBindingArgs[struct{}, api.DeleteDataSourceBindingParams](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	var confirmation *slug.Slug
	if err := protectedConfirmationFromParam(args.Query.ProtectedEnvironmentConfirmation, &confirmation); err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	return path.invocation(model.Delete, func(ctx context.Context, org slug.Slug) (any, error) {
		return struct{}{}, s.dataSourceRefsService.DeleteEnvironmentBinding(ctx, org, path.Project, path.Pipeline, path.Environment, path.Ref, confirmation, reqctx.AuditActor(ctx))
	}), nil
}
