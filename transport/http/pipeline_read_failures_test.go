package http

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/Braidplane/braidplane-core/service/pipelinetriggersvc"
	"github.com/Braidplane/braidplane-core/service/pipelinewebhooksvc"
)

// A missing project must not be reported as an empty collection or cause a
// follow-up lookup. In particular, replay must first find the recorded delivery.
func TestPipelineReadsAndReplayPropagateMissingProject(t *testing.T) {
	for _, tc := range []struct{ route, operation string }{
		{"GET " + pipelineRequestProjectPath + "/pipelines", "list"},
		{"GET " + pipelineRequestProjectPath + "/pipelines/orders/versions", "versions"},
		{"GET " + pipelineRequestProjectPath + "/pipelines/orders/versions/hash", "version"},
		{"GET " + pipelineRequestProjectPath + "/drift-impact-reports", "reports"},
		{"GET " + pipelineRequestProjectPath + "/drift-impact-reports/report", "report"},
		{"GET " + pipelineRequestProjectPath + "/pipeline-creations", "creations"},
		{"GET " + pipelineRequestProjectPath + "/pipeline-creations/proposal", "creation"},
		{"GET " + pipelineRequestEnvironmentPath + "/pipeline-validation-results", "validations"},
		{"GET " + pipelineRequestEnvironmentPath + "/pipeline-validation-results/record", "validation"},
		{"GET " + pipelineRequestEnvironmentPath + "/pipeline-deployments", "deployments"},
		{"GET " + pipelineRequestEnvironmentPath + "/pipelines/orders/deployment", "deployment"},
		{"GET " + pipelineRequestEnvironmentPath + "/runs/root/progress", "progress"},
		{"GET " + pipelineTriggerCollectionPath + "?pipeline_slug=orders", "triggers"},
		{"GET " + pipelineTriggerCollectionPath + "/nightly", "trigger"},
		{"GET " + pipelineTriggerCollectionPath + "/nightly/fires", "fires"},
		{"GET " + pipelineTriggerCollectionPath + "/inbound/deliveries", "deliveries"},
		{"GET " + pipelineTriggerCollectionPath + "/inbound/deliveries/event", "delivery"},
		{"POST " + pipelineTriggerCollectionPath + "/inbound/deliveries/event/replay", "delivery"},
	} {
		t.Run(tc.route, func(t *testing.T) {
			missing := xerror.NotFound(xerror.Project)
			var calls []string
			fail := func(op string) error { calls = append(calls, op); return missing }
			cfg := testServerConfig{
				pipelinesService: &fakePipelinesService{
					ListFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, model.ListRequest) (model.ListResponse[*pipelinesvc.PipelineSummary], error) {
						return model.ListResponse[*pipelinesvc.PipelineSummary]{}, fail("list")
					},
					ListVersionsFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, *model.ListRequest) (model.ListResponse[*pipelinesvc.PipelineVersionSummary], error) {
						return model.ListResponse[*pipelinesvc.PipelineVersionSummary]{}, fail("versions")
					},
					GetVersionFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, string) (*pipelinesvc.PipelineVersionDetail, error) {
						return nil, fail("version")
					},
					ListDriftImpactReportsFn: func(context.Context, slug.Slug, pipelinesvc.DriftImpactReportFilters) ([]*pipelinesvc.DriftImpactReport, error) {
						return nil, fail("reports")
					},
					GetDriftImpactReportFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug) (*pipelinesvc.DriftImpactReport, error) {
						return nil, fail("report")
					},
					ListValidationResultsFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, pipelinesvc.ValidationHistoryPrincipal, pipelinesvc.PipelineValidationResultFilters, model.ListRequest) (model.ListResponse[*pipelinesvc.PipelineValidationResultRecord], error) {
						return model.ListResponse[*pipelinesvc.PipelineValidationResultRecord]{}, fail("validations")
					},
					GetValidationResultFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, pipelinesvc.ValidationHistoryPrincipal, slug.Slug) (*pipelinesvc.PipelineValidationResultRecord, error) {
						return nil, fail("validation")
					},
					ListDeploymentsFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, *model.ListRequest) (model.ListResponse[*pipelinesvc.PipelineDeploymentDetail], error) {
						return model.ListResponse[*pipelinesvc.PipelineDeploymentDetail]{}, fail("deployments")
					},
					GetDeploymentFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*pipelinesvc.PipelineDeploymentDetail, error) {
						return nil, fail("deployment")
					},
					GetRunProgressFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, string, int64, int) (*pipelinesvc.RunProgress, error) {
						return nil, fail("progress")
					},
				},
				pipelineCreationsService: fakeCreationService{
					list: func(context.Context, slug.Slug, slug.Slug, model.ListRequest) (*pipelinesvc.CreationProposalPage, error) {
						return nil, fail("creations")
					},
					get: func(context.Context, slug.Slug, slug.Slug, slug.Slug) (*pipelinesvc.CreationProposal, error) {
						return nil, fail("creation")
					},
				},
				pipelineTriggersService: &fakePipelineTriggersService{
					ListPipelineTriggersFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, model.PipelineTriggerListRequest) (model.ListResponse[model.PipelineTrigger], error) {
						return model.ListResponse[model.PipelineTrigger]{}, fail("triggers")
					},
					GetPipelineTriggerFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*model.PipelineTrigger, error) {
						return nil, fail("trigger")
					},
					ListPipelineScheduleFiresFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug, model.ListRequest) (pipelinetriggersvc.ScheduleFireList, error) {
						return pipelinetriggersvc.ScheduleFireList{}, fail("fires")
					},
				},
				pipelineWebhookService: &fakePipelineWebhookService{
					listFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug, bool, model.ListRequest) (model.ListResponse[pipelinewebhooksvc.DeliveryDiagnostic], error) {
						return model.ListResponse[pipelinewebhooksvc.DeliveryDiagnostic]{}, fail("deliveries")
					},
					getFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug, string) (pipelinewebhooksvc.DeliveryDiagnostic, error) {
						return pipelinewebhooksvc.DeliveryDiagnostic{}, fail("delivery")
					},
					replayFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug, string) (pipelinewebhooksvc.DeliveryDiagnostic, error) {
						return pipelinewebhooksvc.DeliveryDiagnostic{}, fail("replay")
					},
				},
			}
			resp := sendPipelineHandlerRequest(t, cfg, tc.route, nil)
			defer func() { require.NoError(t, resp.Body.Close()) }()
			require.Equal(t, []string{tc.operation}, calls)
			require.Equal(t, http.StatusNotFound, resp.StatusCode)
			assertErrorResponse(t, resp, apierror.New(http.StatusNotFound, missing.Code(), missing.Message()))
		})
	}
}

func TestPipelineReadsRejectIncompleteServiceRecords(t *testing.T) {
	for _, path := range []string{"", "/orders", "/orders/draft", "/orders/versions/hash"} {
		t.Run("pipelines"+path, func(t *testing.T) {
			detail := testPipelineDetail(time.Unix(100, 0), nil, new(" "), nil, nil)
			calls := 0
			service := &fakePipelinesService{
				ListFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, model.ListRequest) (model.ListResponse[*pipelinesvc.PipelineSummary], error) {
					calls++
					return model.ListResponse[*pipelinesvc.PipelineSummary]{Items: []*pipelinesvc.PipelineSummary{detail.Summary}}, nil
				},
				GetFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*pipelinesvc.PipelineDetail, error) {
					calls++
					return detail, nil
				},
				GetDraftFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*pipelinesvc.PipelineDraftDetail, error) {
					calls++
					return &pipelinesvc.PipelineDraftDetail{}, nil
				},
				GetVersionFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, string) (*pipelinesvc.PipelineVersionDetail, error) {
					calls++
					return &pipelinesvc.PipelineVersionDetail{}, nil
				},
			}
			resp := sendPipelineHandlerRequest(t, testServerConfig{pipelinesService: service}, "GET "+pipelineRequestProjectPath+"/pipelines"+path, nil)
			defer func() { require.NoError(t, resp.Body.Close()) }()
			require.Equal(t, 1, calls)
			require.Equal(t, http.StatusInternalServerError, resp.StatusCode)
			assertErrorResponse(t, resp, apierror.InternalServerError())
		})
	}
}
