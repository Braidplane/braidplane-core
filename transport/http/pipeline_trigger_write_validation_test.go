package http

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

const pipelineTriggerCollectionPath = pipelineRequestEnvironmentPath + "/pipeline-triggers"

func nightlyOrdersTriggerRequest() api.NewPipelineTrigger {
	return api.NewPipelineTrigger{
		Name: "Nightly", Type: api.PipelineTriggerTypeSchedule, PipelineSlug: "orders", Enabled: true,
		VersionPolicy: testHTTPTriggerLatestPolicyAPI(), RetryPolicy: testHTTPTriggerNoRetryPolicyAPI(),
		Schedule: &api.PipelineTriggerScheduleConfig{Cron: "0 2 * * *", Timezone: "UTC", MisfirePolicy: api.PipelineTriggerScheduleMisfirePolicySkip},
	}
}

func artifactHandoffTriggerRequest() api.NewPipelineTrigger {
	body := nightlyOrdersTriggerRequest()
	body.Type = api.PipelineTriggerTypeCompletion
	body.Schedule = nil
	body.Completion = &api.PipelineTriggerCompletionConfig{
		UpstreamPipelineSlug: "source", Condition: "success", ExecutionGrantEnabled: true,
		ArtifactHandoff: &api.PipelineArtifactHandoff{UpstreamSinkStepSlug: "write", DownstreamQueryStepSlug: "read"},
	}
	return body
}

func TestPipelineTriggerInvalidDefinitionsPreventWrites(t *testing.T) {
	for _, tc := range []struct {
		name    string
		fixture func() api.NewPipelineTrigger
		change  func(*api.NewPipelineTrigger)
	}{
		{"type", nightlyOrdersTriggerRequest, func(r *api.NewPipelineTrigger) { r.Type = "other" }},
		{"pipeline", nightlyOrdersTriggerRequest, func(r *api.NewPipelineTrigger) { r.PipelineSlug = "bad_id" }},
		{"version", nightlyOrdersTriggerRequest, func(r *api.NewPipelineTrigger) { r.VersionPolicy.Mode = "other" }},
		{"retry", nightlyOrdersTriggerRequest, func(r *api.NewPipelineTrigger) {
			r.RetryPolicy.RetryableFailureKinds = []api.PipelineTriggerRetryFailureKind{"other"}
		}},
		{"lead time", nightlyOrdersTriggerRequest, func(r *api.NewPipelineTrigger) { r.Schedule.PreflightLeadTime = new("tomorrow") }},
		{"upstream", artifactHandoffTriggerRequest, func(r *api.NewPipelineTrigger) { r.Completion.UpstreamPipelineSlug = "bad_id" }},
		{"condition", artifactHandoffTriggerRequest, func(r *api.NewPipelineTrigger) { r.Completion.Condition = "other" }},
		{"sink", artifactHandoffTriggerRequest, func(r *api.NewPipelineTrigger) { r.Completion.ArtifactHandoff.UpstreamSinkStepSlug = "bad_id" }},
		{"query", artifactHandoffTriggerRequest, func(r *api.NewPipelineTrigger) { r.Completion.ArtifactHandoff.DownstreamQueryStepSlug = "bad_id" }},
	} {
		for _, route := range []string{"POST " + pipelineTriggerCollectionPath, "PUT " + pipelineTriggerCollectionPath + "/nightly"} {
			t.Run(tc.name+"/"+route, func(t *testing.T) {
				body := tc.fixture()
				tc.change(&body)
				calls := 0
				service := &fakePipelineTriggersService{
					CreatePipelineTriggerFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, model.NewPipelineTrigger, model.EventActor) (*model.PipelineTrigger, error) {
						calls++
						return nil, xerror.AlreadyExists(xerror.PipelineTrigger)
					},
					UpdatePipelineTriggerFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug, model.UpdatePipelineTrigger, model.EventActor) (*model.PipelineTrigger, error) {
						calls++
						return nil, xerror.AlreadyExists(xerror.PipelineTrigger)
					},
				}
				resp := sendPipelineHandlerRequest(t, testServerConfig{pipelineTriggersService: service}, route, body)
				defer func() { require.NoError(t, resp.Body.Close()) }()
				requirePipelineValidationPrefix(t, resp, "Invalid pipeline trigger request:")
				require.Zero(t, calls)
			})
		}
	}
}

func TestPipelineTriggerWriteConflictsPreserveReviewedPin(t *testing.T) {
	conflict := xerror.AlreadyExists(xerror.PipelineTrigger)
	var calls []slug.Slug
	var reviewed *model.PipelineTriggerReviewedPin
	service := &fakePipelineTriggersService{
		CreatePipelineTriggerFn: func(_ context.Context, _, _, _ slug.Slug, r model.NewPipelineTrigger, _ model.EventActor) (*model.PipelineTrigger, error) {
			calls = append(calls, r.Slug)
			return nil, conflict
		},
		UpdatePipelineTriggerFn: func(_ context.Context, _, _, _, trigger slug.Slug, r model.UpdatePipelineTrigger, _ model.EventActor) (*model.PipelineTrigger, error) {
			calls = append(calls, trigger)
			reviewed = r.ReviewedPin
			return nil, conflict
		},
	}
	cfg := testServerConfig{pipelineTriggersService: service}
	body := nightlyOrdersTriggerRequest()
	body.Slug = new("nightly")
	resp := sendPipelineHandlerRequest(t, cfg, "POST "+pipelineTriggerCollectionPath, body)
	defer func() { require.NoError(t, resp.Body.Close()) }()
	require.Equal(t, http.StatusConflict, resp.StatusCode)
	assertErrorResponse(t, resp, apierror.New(http.StatusConflict, conflict.Code(), conflict.Message()))
	require.Equal(t, []slug.Slug{"nightly"}, calls)
	update := api.UpdatePipelineTrigger{
		Name: body.Name, Type: body.Type, PipelineSlug: body.PipelineSlug, Schedule: body.Schedule, RetryPolicy: body.RetryPolicy,
		VersionPolicy: api.PipelineTriggerVersionPolicy{Mode: api.PipelineTriggerVersionPolicyModePinned, PinnedVersionHash: new("version")},
		ReviewedPin:   &api.PipelineTriggerReviewedPin{DeploymentRevision: 3, PreviewDigest: "preview", CompiledPlanDigest: "plan", ResolutionInputs: &map[string]api.DeploymentResolutionInput{"region": {Value: "eu", Revision: "v2"}}},
	}
	updated := sendPipelineHandlerRequest(t, cfg, "PUT "+pipelineTriggerCollectionPath+"/daily", update)
	defer func() { require.NoError(t, updated.Body.Close()) }()
	require.Equal(t, http.StatusConflict, updated.StatusCode)
	assertErrorResponse(t, updated, apierror.New(http.StatusConflict, conflict.Code(), conflict.Message()))
	require.Equal(t, []slug.Slug{"nightly", "daily"}, calls)
	require.Equal(t, &model.PipelineTriggerReviewedPin{DeploymentRevision: 3, PreviewDigest: "preview", CompiledPlanDigest: "plan", ResolutionInputs: map[string]model.PipelineTriggerResolutionInput{"region": {Value: "eu", Revision: "v2"}}}, reviewed)
}
