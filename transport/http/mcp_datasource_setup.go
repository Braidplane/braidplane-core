package http

import (
	"context"
	"encoding/json"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

func (s *server) prepareMCPDataSourceSetup(_ json.RawMessage) (MCPInvocation, error) {
	return MCPInvocation{
		Action: model.Create, Resource: model.ResourceDataSources,
		Execute: func(_ context.Context, org slug.Slug) (any, error) {
			return s.dataSourceSetup(org)
		},
	}, nil
}
