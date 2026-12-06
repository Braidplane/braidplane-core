package http

import (
	"context"
	"encoding/json"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

func (s *server) prepareMCPGetOrganizationRetentionPolicy(_ json.RawMessage) (MCPInvocation, error) {
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceOrganizations,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.getOrganizationRetentionPolicy(ctx, org)
		},
	}, nil
}

func (s *server) prepareMCPListOrganizationRetentionRuns(_ json.RawMessage) (MCPInvocation, error) {
	return MCPInvocation{
		Action: model.Read, Resource: model.ResourceOrganizations,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.listOrganizationRetentionRuns(ctx, org)
		},
	}, nil
}

func (s *server) prepareMCPUpdateOrganizationRetentionPolicy(raw json.RawMessage) (MCPInvocation, error) {
	var args struct {
		Body struct {
			QueryExecutionRetentionDays   mcpInteger `json:"query_execution_retention_days"`
			ReplayCheckpointRetentionDays mcpInteger `json:"replay_checkpoint_retention_days"`
			RunHistoryRetentionDays       mcpInteger `json:"run_history_retention_days"`
			EventLogRetentionDays         mcpInteger `json:"event_log_retention_days"`
		} `json:"body"`
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return MCPInvocation{}, err
	}
	return MCPInvocation{
		Action: model.Update, Resource: model.ResourceOrganizations,
		Execute: func(ctx context.Context, org slug.Slug) (any, error) {
			return s.updateOrganizationRetentionPolicy(ctx, org, api.OrganizationRetentionPolicy{
				QueryExecutionRetentionDays:   int(args.Body.QueryExecutionRetentionDays),
				ReplayCheckpointRetentionDays: int(args.Body.ReplayCheckpointRetentionDays),
				RunHistoryRetentionDays:       int(args.Body.RunHistoryRetentionDays),
				EventLogRetentionDays:         int(args.Body.EventLogRetentionDays),
			})
		},
	}, nil
}
