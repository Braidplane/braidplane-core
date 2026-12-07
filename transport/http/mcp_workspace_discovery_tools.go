package http

import (
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	workspace "github.com/Braidplane/braidplane-core/pkg/connector/googleworkspace"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

func prepareMCPWorkspaceDiscovery[Args, Result any](
	raw json.RawMessage, action model.Action,
	execute func(context.Context, slug.Slug, slug.Slug, Args) (Result, error),
) (MCPInvocation, error) {
	source, err := mcpDataSourceTarget(raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	var args Args
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: action, Resource: model.ResourceDataSources, Target: source,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return execute(ctx, org, source.Slug, args)
		},
	}, nil
}

func (s *server) prepareMCPListGoogleWorkspaceFiles(raw json.RawMessage) (MCPInvocation, error) {
	type args struct {
		Query api.ListGoogleWorkspaceFilesParams `json:"query"`
	}
	return prepareMCPWorkspaceDiscovery(raw, model.Read, func(ctx context.Context, org, source slug.Slug, args args) (api.GoogleWorkspaceFileDiscovery, error) {
		return s.listGoogleWorkspaceFiles(ctx, org, source, args.Query)
	})
}

type mcpGoogleWorkspaceFileArgs struct {
	Path struct {
		FileID string `json:"file_id"`
	} `json:"path"`
}

func (s *server) prepareMCPGetGoogleWorkspaceFile(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPWorkspaceDiscovery(raw, model.Read, func(ctx context.Context, org, source slug.Slug, args mcpGoogleWorkspaceFileArgs) (api.GoogleWorkspaceFile, error) {
		return s.getGoogleWorkspaceFile(ctx, org, source, args.Path.FileID)
	})
}

func (s *server) prepareMCPGetGoogleWorkspaceWorksheets(raw json.RawMessage) (MCPInvocation, error) {
	return prepareMCPWorkspaceDiscovery(raw, model.Read, func(ctx context.Context, org, source slug.Slug, args mcpGoogleWorkspaceFileArgs) (*workspace.Metadata, error) {
		return s.datasourcesService.GetGoogleWorkspaceWorksheets(ctx, org, source, args.Path.FileID)
	})
}

func (s *server) prepareMCPVerifyGoogleWorkspaceFiles(raw json.RawMessage) (MCPInvocation, error) {
	type args struct {
		Body api.GoogleWorkspaceVerificationRequest `json:"body"`
	}
	return prepareMCPWorkspaceDiscovery(raw, model.Update, func(ctx context.Context, org, source slug.Slug, args args) (api.GoogleWorkspaceFileDiscovery, error) {
		return s.verifyGoogleWorkspaceFiles(ctx, org, source, reqctx.AuditActor(ctx), args.Body)
	})
}
