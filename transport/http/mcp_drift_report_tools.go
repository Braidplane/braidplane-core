package http

import (
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

func (s *server) prepareMCPListDriftImpactReports(raw json.RawMessage) (MCPInvocation, error) {
	type query struct {
		api.ListDriftImpactReportsParams
		Limit *mcpPageLimit `json:"limit"`
	}
	args, err := parseMCPPipelineArgs[struct{}, query](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	params := args.Query.ListDriftImpactReportsParams
	if args.Query.Limit != nil {
		params.Limit = new(int(*args.Query.Limit))
	}
	selection, err := selectDriftReportPipeline(args.Path.Project, params.PipelineSlug)
	if err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourcePipelines, Target: selection.target, CheckPurpose: selection.purpose,
		AdditionalChecks: []MCPAdditionalCheck{{Resource: model.ResourceDataSources}},
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.listDriftReports(ctx, org, args.Path.Project, selection.filter, params)
		},
	}, nil
}

func (s *server) prepareMCPGetDriftImpactReport(raw json.RawMessage) (MCPInvocation, error) {
	args, err := parseMCPPipelineArgs[struct{}, struct{}](raw)
	if err != nil {
		return MCPInvocation{}, err
	}
	path := args.Path
	invocation := path.read("drift_impact_reports", path.Report, func(ctx context.Context, org slug.Slug) (any, error) {
		return s.getDriftReport(ctx, org, path.Project, path.Report)
	})
	invocation.AdditionalChecks = []MCPAdditionalCheck{{Resource: model.ResourceDataSources}}
	return invocation, nil
}
