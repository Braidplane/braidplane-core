package http

import (
	"context"
	"encoding/json"
	"io"
	stdhttp "net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
)

func TestPipelineCatalogRESTAndMCPPagination(t *testing.T) {
	t.Parallel()
	want := &model.ListRequest{Limit: 1, Cursor: "boundary+cursor", Direction: model.ListDirectionPrev}
	created := time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC)
	svc := &fakePipelinesService{
		ListVersionsFn: func(_ context.Context, org, project, pipeline slug.Slug, got *model.ListRequest) (model.ListResponse[*pipelinesvc.PipelineVersionSummary], error) {
			require.Equal(t, []slug.Slug{"acme", "default", "fixture"}, []slug.Slug{org, project, pipeline})
			require.Equal(t, want, got)
			return model.ListResponse[*pipelinesvc.PipelineVersionSummary]{
				Items:   []*pipelinesvc.PipelineVersionSummary{{PipelineSlug: pipeline, SpecHash: "fixture-version", CreatedAt: created}},
				HasMore: true, NextCursor: new("next-version"),
			}, nil
		},
		ListDeploymentsFn: func(_ context.Context, org, project, environment slug.Slug, got *model.ListRequest) (model.ListResponse[*pipelinesvc.PipelineDeploymentDetail], error) {
			require.Equal(t, []slug.Slug{"acme", "default", "dev"}, []slug.Slug{org, project, environment})
			require.Equal(t, want, got)
			return model.ListResponse[*pipelinesvc.PipelineDeploymentDetail]{
				Items: []*pipelinesvc.PipelineDeploymentDetail{{
					ProjectSlug: project, EnvironmentSlug: environment, PipelineSlug: "fixture",
					DeployedByActorType: "system", UpdatedAt: created, DeployedAt: created,
				}},
				HasMore: true, NextCursor: new("next-deployment"),
			}, nil
		},
	}

	app, sessions := newTestApp(t, testServerConfig{pipelinesService: svc})
	s := &server{pipelinesService: svc}
	for _, tc := range []struct {
		name, path, input string
		prepare           func(json.RawMessage) (MCPInvocation, error)
	}{
		{"versions", "/pipelines/fixture/versions", `"pipeline_slug":"fixture"`, s.prepareMCPListPipelineVersions},
		{"deployments", "/environments/dev/pipeline-deployments", `"environment_slug":"dev"`, s.prepareMCPListPipelineDeployments},
	} {
		t.Run(tc.name, func(t *testing.T) {
			restReq := jsonRequest(t, stdhttp.MethodGet, "/organizations/acme/projects/default"+tc.path+
				"?limit=1&cursor=boundary%2Bcursor&direction=prev", nil)
			rest := authenticatedRequest(t, app, sessions, "test-user", restReq)
			defer func() { _ = rest.Body.Close() }()
			require.Equal(t, stdhttp.StatusOK, rest.StatusCode)
			body, err := io.ReadAll(rest.Body)
			require.NoError(t, err)

			invoke, err := tc.prepare(json.RawMessage(`{"path":{"project_slug":"default",` + tc.input +
				`},"query":{"limit":1,"cursor":"boundary+cursor","direction":"prev"}}`))
			require.NoError(t, err)
			data, err := invoke.Execute(t.Context(), "acme")
			require.NoError(t, err)
			mcp, err := json.Marshal(data)
			require.NoError(t, err)
			require.JSONEq(t, string(body), string(mcp))
		})
	}
}
