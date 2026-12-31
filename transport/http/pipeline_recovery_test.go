package http

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	api "github.com/Braidplane/braidplane-core/api-schema/gen/server"
	"github.com/Braidplane/braidplane-core/pkg/apierror"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/must"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
	"github.com/stretchr/testify/require"
)

func TestRecoverPipelineRunEnforcesExecuteAndRuntimeScope(t *testing.T) {
	t.Parallel()
	for _, allowed := range []bool{true, false} {
		t.Run(map[bool]string{true: "allowed", false: "denied"}[allowed], func(t *testing.T) {
			called := false
			app, store := newTestApp(t, testServerConfig{
				authService: fakeAuthService{CanFn: func(_ context.Context, input authorization.Input) (bool, error) {
					require.Equal(t, model.Execute, input.Action)
					return allowed, nil
				}},
				pipelinesService: &fakePipelinesService{recoverRunFn: func(_ context.Context, org, project, environment, run slug.Slug, confirmation *slug.Slug, actor model.EventActor, _ pipelinerun.RunSourceSummary) (*pipelinesvc.PipelineRunDetail, error) {
					called = true
					require.Equal(t, slug.Slug("acme"), org)
					require.Equal(t, slug.Slug("ops"), project)
					require.Equal(t, slug.Slug("dev"), environment)
					require.Equal(t, slug.Slug("original"), run)
					require.Equal(t, slug.Slug("dev"), *confirmation)
					require.Equal(t, model.EventActorTypeUser, actor.Type)
					return &pipelinesvc.PipelineRunDetail{Metadata: pipelinesvc.PipelineRunMetadata{RunSlug: "recovery", Status: "failed"}}, xerror.ReplayUnsafe()
				}},
			})
			request := jsonRequest(t, http.MethodPost, "/organizations/acme/projects/ops/environments/dev/runs/original:recover", map[string]any{"protected_environment_confirmation": "dev"})
			response := authenticatedRequest(t, app, store, must.Slug("alice"), request)
			defer func() { _ = response.Body.Close() }()
			if !allowed {
				require.Equal(t, http.StatusForbidden, response.StatusCode)
				require.False(t, called)
				return
			}
			require.True(t, called)
			require.Equal(t, http.StatusOK, response.StatusCode)
			var record api.PipelineRunRecord
			require.NoError(t, json.NewDecoder(response.Body).Decode(&record))
			require.Equal(t, "recovery", record.Metadata.RunSlug)
			require.Equal(t, api.PipelineRunMetadataStatusFailed, record.Metadata.Status)
		})
	}
}

func TestPreparePipelineRunRecoveryRequiresTrustedBrowserOrigin(t *testing.T) {
	t.Parallel()
	app, store := newTestApp(t, testServerConfig{authService: allowAuthorizationService()})
	req := jsonRequest(t, http.MethodGet, "/organizations/acme/projects/ops/environments/prod/runs/run-1/recovery-review", nil)
	resp := authenticatedRequest(t, app, store, must.Slug("alice"), req)
	defer func() { require.NoError(t, resp.Body.Close()) }()
	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
	assertErrorResponse(t, resp, apierror.New(http.StatusServiceUnavailable, "PIPELINE_RECOVERY_REVIEW_UNAVAILABLE", "The first-party recovery review is unavailable"))
}

func TestRunTimelinePreservesSafeSinkDeliveryDiagnostics(t *testing.T) {
	t.Parallel()
	timeline := toAPIPipelineRunTimeline(pipelinerun.RunTimeline{Snapshots: []pipelinerun.StepSnapshot{{Step: "write", Kind: "sink", Input: pipelinerun.StepInputSnapshot{
		SinkReplayStrategy: "naturally_idempotent", SinkReplayMethod: "deterministic_external_write", SinkReplayDecision: "skip_ledger_succeeded", SinkEffectState: pipelinerun.SinkEffectStateSucceeded, SinkDeliveryOutcome: "confirmed",
	}}}})
	input := timeline.Snapshots[0].Input
	require.Equal(t, "confirmed", string(*input.SinkDeliveryOutcome))
	require.Equal(t, "Recovery skips this confirmed write.", *input.SinkRecoveryHint)
	require.Equal(t, "succeeded", string(*input.SinkEffectState))
	require.Equal(t, "naturally_idempotent", string(*input.SinkReplayStrategy))
	require.Equal(t, "skip_ledger_succeeded", *input.SinkReplayDecision)
	require.Equal(t, "deterministic_external_write", *input.SinkReplayMethod)
}

func TestSinkRecoveryHintUsesVisibleRunEvidence(t *testing.T) {
	t.Parallel()
	run := &pipelinesvc.PipelineRunDetail{Timeline: pipelinerun.RunTimeline{Snapshots: []pipelinerun.StepSnapshot{
		{Step: "export", Kind: "sink", Input: pipelinerun.StepInputSnapshot{
			SinkDeliveryOutcome: "unknown", SinkReplayStrategy: "naturally_idempotent",
			SinkEffectState: pipelinerun.SinkEffectStateInProgress, OperationType: "s3", ParameterKeys: []string{"overwrite"},
		}},
		{Step: "legacy", Kind: "sink"},
		{Step: "unsafe", Kind: "sink", Input: pipelinerun.StepInputSnapshot{SinkDeliveryOutcome: "confirmed", SinkReplayStrategy: "unsafe"}},
	}}}
	full := toAPIPipelineRunTimeline(run.Timeline)
	require.Contains(t, *full.Snapshots[0].Input.SinkRecoveryHint, "deterministic overwrite")
	require.Nil(t, full.Snapshots[1].Input.SinkRecoveryHint)
	require.Contains(t, *full.Snapshots[2].Input.SinkRecoveryHint, "blocked")
	delegated := delegatedRunRecord(run, api.PipelineRunMetadata{}, "acme")
	require.NoError(t, boundMCPRunDetail(&delegated))
	safe := delegated.Timeline.Snapshots[0].Input
	require.Nil(t, safe.OperationType)
	require.Empty(t, safe.ParameterKeys)
	require.Contains(t, *safe.SinkRecoveryHint, "ledger already has a claim")
	require.NotContains(t, *safe.SinkRecoveryHint, "S3")
	encoded, err := json.Marshal(delegated.Timeline.Snapshots)
	require.NoError(t, err)
	require.Contains(t, string(encoded), `"sink_recovery_hint"`)
	require.NotContains(t, string(encoded), "overwrite")
	require.Nil(t, delegated.Timeline.Snapshots[1].Input.SinkRecoveryHint)
	require.Equal(t, full.Snapshots[2].Input.SinkRecoveryHint, delegated.Timeline.Snapshots[2].Input.SinkRecoveryHint)
}

func TestReceiptEvidenceUsesSameSafeGuidanceForDelegatedReads(t *testing.T) {
	detail := &pipelinesvc.PipelineRunDetail{Timeline: pipelinerun.RunTimeline{
		ReceiptSteps: []pipelinerun.ReceiptStep{{Step: "details", State: "verification_available"}, {Step: "totals", State: "unvisited"}, {Step: "empty", State: "no_op"}, {Step: "catalog", State: "confirmed"}, {Step: "rejected", State: "blocked", Refusal: "drift"}, {Step: "restricted", State: "blocked", Refusal: "denied"}, {Step: "future", State: "private-state", Refusal: "private-error"}, {Step: "preflight", State: "failed"}, {Step: "private-invalid slug", State: "confirmed"}},
		Snapshots:    []pipelinerun.StepSnapshot{{Step: "details", Input: pipelinerun.StepInputSnapshot{SinkDeliveryOutcome: "unknown", DataSourceSlug: "private-source", OperationRef: "private-op", ParameterKeys: []string{"private-key"}}}},
	}}
	full := toAPIPipelineRunRecord(detail)
	delegated := delegatedRunRecord(detail, api.PipelineRunMetadata{}, "acme")
	require.Equal(t, full.PostgresRecovery, delegated.PostgresRecovery)
	for _, record := range []api.PipelineRunRecord{full, delegated} {
		raw, err := json.Marshal(record)
		require.NoError(t, err)
		require.NotContains(t, string(raw), "private-")
		require.Equal(t, new(true), record.DiagnosticsTruncated)
		require.NotContains(t, string(raw), `"refusal"`)
		require.NotContains(t, string(raw), `"drift"`)
		require.Len(t, *record.PostgresRecovery, 8)
		for i, want := range []string{"Verification available", "Unvisited", "No-op", "Confirmed", "differs", "Access denied", "Blocked", "Failed before dispatch"} {
			require.Contains(t, (*record.PostgresRecovery)[i].Guidance, want)
		}
		require.Equal(t, (*record.PostgresRecovery)[0].Guidance, *record.Timeline.Snapshots[0].Input.SinkRecoveryHint)
	}
}
