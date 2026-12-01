package http

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"testing"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil/fakes"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/stretchr/testify/require"
)

func TestPreviewDeploymentDoesNotDiscloseUnauthorizedTarget(t *testing.T) {
	t.Parallel()
	for _, denied := range []model.Resource{model.ResourceDataSources, model.ResourceQueries} {
		t.Run(denied.String(), func(t *testing.T) {
			app, session := newTestApp(t, testServerConfig{
				authService: fakeAuthService{CanFn: func(_ context.Context, input authorization.Input) (bool, error) {
					require.Equal(t, "previewPipelineDeployment", input.Operation)
					require.Equal(t, model.Read, input.Action)
					switch input.Resource {
					case model.ResourcePipelines:
						require.Equal(t, model.AuthorizationTarget{Kind: "deployment_targets", ProjectSlug: "default", EnvironmentSlug: "dev", Slug: "sync"}, input.Target)
					case model.ResourceDataSources:
						require.Equal(t, model.AuthorizationTarget{Kind: "datasources", Slug: "restricted-warehouse"}, input.Target)
					case model.ResourceQueries:
						require.Equal(t, model.AuthorizationTarget{Kind: "queries", DataSourceSlug: "restricted-warehouse", Slug: "store-orders"}, input.Target)
					default:
						t.Errorf("unexpected resource %s", input.Resource)
					}
					return input.Resource != denied, nil
				}},
				admissionService: &fakes.AdmissionService{CheckWriteAccessFn: func(context.Context, slug.Slug) error {
					return fmt.Errorf("preview requested write admission")
				}},
				pipelinesService: &fakePipelinesService{PreviewDeploymentFn: func(ctx context.Context, _, _, _, _ slug.Slug, req pipelinesvc.DeployPipelineRequest) (*pipelinesvc.PipelineDeploymentPreview, error) {
					if err := req.PreviewAccess(ctx, "restricted-warehouse", "", false); err != nil {
						return nil, err
					}
					return nil, req.PreviewAccess(ctx, "restricted-warehouse", "store-orders", false)
				}},
			})
			request := jsonRequest(t, http.MethodPost, "/organizations/acme/projects/default/environments/dev/pipelines/sync/deployment:preview", map[string]string{"spec_hash": "abc"})
			response := authenticatedRequest(t, app, session, "test-user", request)
			defer func() { require.NoError(t, response.Body.Close()) }()
			require.Equal(t, "no-store", response.Header.Get("Cache-Control"))
			require.Equal(t, http.StatusForbidden, response.StatusCode)
			raw, err := io.ReadAll(response.Body)
			require.NoError(t, err)
			require.NotContains(t, string(raw), "restricted-warehouse")
			require.NotContains(t, string(raw), "store-orders")
			require.Contains(t, string(raw), "PIPELINE_DEPLOYMENT_TARGET_FORBIDDEN")
		})
	}
}
