package pipelinesvc

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/pipelineruns"
	pipelinesrepo "github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

func TestVerifiedEventSelectionRequiresExactStoredVersion(t *testing.T) {
	t.Parallel()
	actor := model.UserEventActor("editor")
	source := testRunSource(actor)
	ctx := t.Context()
	runtime := &fakePipelineRuntime{}
	var hashes []string
	store := &fakeServicePipelineStore{
		findDeploymentFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*pipelinesrepo.PipelineDeployment, error) {
			return &pipelinesrepo.PipelineDeployment{CurrentVersionSpecHash: "deployed"}, nil
		},
		findVersionBySpecHashFn: func(_ context.Context, _, _, _ slug.Slug, hash string) (*pipelinesrepo.PipelineVersion, error) {
			hashes = append(hashes, hash)
			return nil, pipelinesrepo.ErrPipelineVersionNotFound
		},
		findVersionBySpecHashPrefixFn: func(context.Context, slug.Slug, slug.Slug, slug.Slug, string) (*pipelinesrepo.PipelineVersion, error) {
			t.Fatal("verified events require exact hashes")
			return nil, errFakeRepositoryMethodNotUsed
		},
	}
	svc := &service{pipelineStore: store, admission: testAdmissionService(), runtime: runtime}
	event := json.RawMessage(`{"id":"delivery"}`)
	for _, hash := range []string{" ", " pinned "} {
		run, err := svc.ExecuteVerifiedEventVersion(ctx, "acme", "data", "dev", "sync", hash, nil, actor, source, nil, event)
		require.Nil(t, run)
		require.ErrorIs(t, err, ErrPipelineExecutionNotStarted)
		if hash == " " {
			require.ErrorIs(t, err, xerror.InvalidRequired(xerror.PipelineVersion))
		} else {
			require.ErrorIs(t, err, pipelinesrepo.ErrPipelineVersionNotFound)
		}
	}
	run, err := svc.ExecuteVerifiedEvent(ctx, "acme", "data", "dev", "sync", nil, actor, source, nil, event)
	require.Nil(t, run)
	require.ErrorIs(t, err, ErrPipelineExecutionNotStarted)
	require.ErrorIs(t, err, pipelinesrepo.ErrPipelineVersionNotFound)
	require.Equal(t, []string{"pinned", "deployed"}, hashes)
	require.Zero(t, runtime.executeCalls)
}

func TestExecutionHistoryRecordsOnlyBindingValidationFailures(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		failure  error
		records  int
		writeErr error
	}{
		{"missing runtime variable", xerror.InvalidInput(xerror.RuntimeVariable).Detail("input.customer is required"), 1, nil},
		{"history unavailable", xerror.InvalidInput(xerror.RuntimeVariable).Detail("input.customer is required"), 1, context.DeadlineExceeded},
		{"interrupted lookup", context.Canceled, 0, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pipeline := testPipelineSpecWithSlug("sync")
			txm := &recordingPipelineGitTxManager{}
			history := &validationHistoryFaultRepo{writeErr: tc.writeErr}
			runtime := &fakePipelineRuntime{}
			svc := &service{
				runtime: runtime, admission: testAdmissionService(), validationResults: history, txm: txm,
				dataSourceRefResolver: &fakeDataSourceRefResolver{err: tc.failure},
				pipelineStore: &runtimeBoundaryPipelineStore{
					deployment: &pipelinesrepo.PipelineDeployment{PipelineSlug: "sync", EnvironmentSlug: "dev", CurrentVersionID: 9, CurrentVersionSpecHash: "deployed"},
					version:    &pipelinesrepo.PipelineVersion{ID: 9, PipelineSlug: "sync", SpecHash: "deployed", SpecJSONB: mustJSON(t, pipeline)},
				},
			}
			actor := model.UserEventActor("editor")
			run, err := svc.Execute(t.Context(), "acme", defaultProjectSlug, "dev", "sync", nil, nil, actor, testRunSource(actor), nil)
			require.Nil(t, run)
			require.ErrorIs(t, err, tc.failure)
			require.NotErrorIs(t, err, context.DeadlineExceeded)
			require.ErrorIs(t, txm.rollbackErr, tc.writeErr)
			require.ErrorIs(t, err, ErrPipelineExecutionNotStarted)
			require.Zero(t, runtime.executeCalls)
			require.Equal(t, tc.records, history.createCalls)
			if tc.records == 0 {
				return
			}
			hash, err := validationSpecHash(pipeline)
			require.NoError(t, err)
			record := history.createdParams
			require.Equal(t, hash, record.SpecHash)
			require.Equal(t, PipelineValidationResultSourceExecute.String(), record.Source)
			require.False(t, record.Valid)
			var diagnostics []PipelineValidationDiagnostic
			require.NoError(t, json.Unmarshal(record.DiagnosticsJSONB, &diagnostics))
			require.Len(t, diagnostics, 1)
			require.Contains(t, diagnostics[0].Message, "input.customer")
		})
	}
}

func TestScheduledActorCannotCrossExecutionModes(t *testing.T) {
	t.Parallel()
	member := slug.Slug("editor")
	system := pipelinerun.RunSourceSummary{Type: model.PipelineRunSourceTypeSchedule, Entrypoint: model.PipelineRunSourceEntrypointScheduler, ActorType: model.EventActorTypeSystem}
	for _, tc := range []struct {
		name     string
		standing bool
		change   func(*pipelinerun.RunSourceSummary)
		detail   string
	}{
		{"standing system", true, func(*pipelinerun.RunSourceSummary) {}, "user or API key"},
		{"standing anonymous", true, func(s *pipelinerun.RunSourceSummary) { s.ActorType = model.EventActorTypeUser }, "requires an actor slug"},
		{"direct user", false, func(s *pipelinerun.RunSourceSummary) { s.ActorType = model.EventActorTypeUser; s.ActorSlug = &member }, "must be system"},
		{"direct system with slug", false, func(s *pipelinerun.RunSourceSummary) { s.ActorSlug = &member }, "must not include"},
		{"absent schedule", false, func(*pipelinerun.RunSourceSummary) {}, "summary is required"},
		{"wrong entrypoint", false, func(s *pipelinerun.RunSourceSummary) { s.Entrypoint = model.PipelineRunSourceEntrypointUI }, "must be scheduler"},
		{"manual with schedule", false, func(s *pipelinerun.RunSourceSummary) {
			s.Type = model.PipelineRunSourceTypeManual
			s.Schedule = &pipelinerun.RunSourceScheduleSummary{}
		}, "only valid for scheduled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := system
			tc.change(&source)
			err := validateScheduledRunSource(source, tc.standing)
			require.ErrorIs(t, err, xerror.InvalidInput(xerror.PipelineRun))
			require.ErrorContains(t, err, tc.detail)
		})
	}
}

func TestVerifiedEventSelectionRejectsBeforeRuntime(t *testing.T) {
	t.Parallel()
	actor := model.UserEventActor("editor")
	source := testRunSource(actor)
	ctx := t.Context()
	runtime := &fakePipelineRuntime{}
	store := &runtimeBoundaryPipelineStore{
		deployment: &pipelinesrepo.PipelineDeployment{PipelineSlug: "sync", EnvironmentSlug: "dev", CurrentVersionID: 9, CurrentVersionSpecHash: "deployed"},
		version:    &pipelinesrepo.PipelineVersion{ID: 9, PipelineSlug: "sync", SpecHash: "deployed", SpecJSONB: mustJSON(t, testPipelineSpecWithSlug("sync"))},
	}
	svc := &service{pipelineStore: store, admission: testAdmissionService(), runtime: runtime}
	event := json.RawMessage(`{"id":"delivery"}`)
	_, err := svc.ExecuteVerifiedEventVersion(ctx, "acme", "data", "dev", "sync", "deployed", nil, actor, source, nil, event)
	require.ErrorIs(t, err, xerror.InvalidInput(xerror.Event))
	require.ErrorIs(t, err, ErrPipelineExecutionNotStarted)
	require.ErrorContains(t, err, "does not declare an input step")
	store.version.SpecJSONB = []byte("{")
	_, err = svc.ExecuteVerifiedEvent(ctx, "acme", "data", "dev", "sync", nil, actor, source, nil, event)
	require.ErrorIs(t, err, ErrPipelineExecutionNotStarted)
	require.ErrorContains(t, err, "decode pipeline version deployed")
	svc.runtime = nil
	_, err = svc.ExecuteVerifiedEvent(ctx, "acme", "data", "dev", "sync", nil, actor, source, nil, event)
	require.ErrorIs(t, err, xerror.ExecutionUnavailable())
	require.ErrorIs(t, err, ErrPipelineExecutionNotStarted)
	_, err = svc.ExecuteVerifiedEventVersion(ctx, "acme", "data", "dev", "sync", "deployed", nil, actor, source, nil, event)
	require.ErrorIs(t, err, xerror.ExecutionUnavailable())
	require.ErrorIs(t, err, ErrPipelineExecutionNotStarted)
	require.Equal(t, 2, store.findVersionBySpecHashCalls)
	require.Zero(t, runtime.executeCalls)
}

func TestQueuedRunVersionFailurePreventsDispatch(t *testing.T) {
	t.Parallel()
	actor := model.UserEventActor("editor")
	source := testRunSource(actor)
	ctx := t.Context()
	runtime := &fakePipelineRuntime{}
	producer := &recordingPipelineRunProducer{}
	store := &runtimeBoundaryPipelineStore{
		deployment:           &pipelinesrepo.PipelineDeployment{PipelineSlug: "sync", EnvironmentSlug: "dev", CurrentVersionID: 9, CurrentVersionSpecHash: "deployed"},
		versionBySpecHashErr: context.DeadlineExceeded,
	}
	svc := &service{pipelineStore: store, admission: testAdmissionService(), runtime: runtime, pipelineRunProducer: producer}
	_, err := svc.StartBackfill(ctx, "acme", "data", "dev", "sync", nil, nil, actor, source, nil, nil)
	require.ErrorIs(t, err, xerror.InvalidInput(xerror.PipelineRun))
	_, err = svc.ExecuteVersion(ctx, "acme", "data", "dev", "sync", " ", nil, nil, actor, source, nil)
	require.ErrorIs(t, err, xerror.InvalidRequired(xerror.PipelineVersion))
	require.Zero(t, store.findDeploymentCalls)
	_, err = svc.StartRun(ctx, "acme", "data", "dev", "sync", nil, nil, actor, source, nil)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	_, err = svc.Execute(ctx, "acme", "data", "dev", "sync", nil, nil, actor, source, nil)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	_, err = svc.ExecuteVersion(ctx, "acme", "data", "dev", "sync", "pinned", nil, nil, actor, source, nil)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, 3, store.findVersionBySpecHashCalls)
	store.versionBySpecHashErr = pipelinesrepo.ErrPipelineVersionNotFound
	store.versionBySpecHashPrefixErr = pipelinesrepo.ErrPipelineVersionAmbiguous
	_, err = svc.ExecuteVersion(ctx, "acme", "data", "dev", "sync", "abc", nil, nil, actor, source, nil)
	require.ErrorIs(t, err, xerror.InvalidInput(xerror.PipelineVersion))
	require.Equal(t, 1, store.findVersionBySpecHashPrefixCalls)
	require.Empty(t, producer.args)
	require.Zero(t, runtime.executeCalls)
}

func TestQueuedRunEnqueueFailureRollsBackSelectedVersion(t *testing.T) {
	t.Parallel()
	actor := model.UserEventActor("editor")
	runtime := &fakePipelineRuntime{}
	producer := &recordingPipelineRunProducer{err: context.DeadlineExceeded}
	txm := &recordingPipelineGitTxManager{}
	store := &runtimeBoundaryPipelineStore{
		deployment: &pipelinesrepo.PipelineDeployment{ID: 5, Revision: 3, PipelineSlug: "sync", EnvironmentSlug: "dev", CurrentVersionID: 9, CurrentVersionSpecHash: "deployed"},
		version:    &pipelinesrepo.PipelineVersion{ID: 9, PipelineSlug: "sync", SpecHash: "deployed", SpecJSONB: mustJSON(t, testPipelineSpecWithSlug("sync"))},
	}
	creates := 0
	run := slug.Slug("manual-sync")
	repo := &fakeRunRepository{createRunFn: func(_ context.Context, _ postgres.DBTX, _, _, _ slug.Slug, params *pipelineruns.CreateRunParams) (*pipelineruns.PipelineRun, error) {
		creates++
		require.Equal(t, run.String(), params.RunSlug)
		require.EqualValues(t, 9, params.PipelineVersionID)
		require.EqualValues(t, 3, *params.DeploymentRevision)
		return &pipelineruns.PipelineRun{}, nil
	}}
	svc := &service{pipelineStore: store, admission: testAdmissionService(), runtime: runtime, pipelineRunProducer: producer, runRepo: repo, txm: txm, proofLinks: newTestProofLinks(), executionClock: fixedClock{at: time.Now().UTC()}}
	detail, err := svc.StartRun(t.Context(), "acme", "data", "dev", "sync", &run, nil, actor, testRunSource(actor), nil)
	require.Nil(t, detail)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorIs(t, txm.rollbackErr, context.DeadlineExceeded)
	require.Equal(t, 1, creates)
	require.Equal(t, run, producer.args.RunSlug)
	require.Equal(t, "deployed", producer.args.PipelineVersionHash)
	require.Zero(t, runtime.executeCalls)
}

func TestQueuedRunRejectsUnboundArtifactProducer(t *testing.T) {
	t.Parallel()
	svc := &service{}
	args := jobs.PipelineRunExecutionArgs{FTPArtifactProducer: &jobs.FTPArtifactProducer{}, RunSlug: "manual-sync", Source: testRunSource(model.UserEventActor("editor"))}
	require.ErrorIs(t, svc.ExecuteQueuedPipelineRun(t.Context(), args), authorization.ErrQueuedDelegationDenied)
}

func TestTriggerProofRejectsChangedDeliveryBeforeExecution(t *testing.T) {
	t.Parallel()
	actor := model.UserEventActor("editor")
	run := slug.Slug("webhook-run")
	target := authorization.StandingWebhookTarget{
		StandingTriggerTarget: authorization.StandingTriggerTarget{Org: "acme", Project: "data", Environment: "dev", Trigger: "orders", Pipeline: "sync", Revision: 2},
		DeliveryID:            "order", DeliveryRecordID: 5, Run: run, Attempt: 1, FinalizeOnly: true,
	}
	ctx := authorization.WithStandingWebhookPublication(t.Context(), target, 9, actor)
	runtime := &fakePipelineRuntime{}
	txm := &recordingPipelineGitTxManager{}
	svc := &service{txm: txm, runtime: runtime}
	version := &pipelinesrepo.PipelineVersion{PipelineSlug: "sync", SpecHash: "deployed"}
	for _, delivery := range []string{"different", "order"} {
		source := pipelinerun.RunSourceSummary{Type: model.PipelineRunSourceTypeWebhook, ActorSlug: actor.Slug, ActorType: actor.Type, AttemptNumber: 1, Webhook: &pipelinerun.RunSourceWebhookSummary{TriggerSlug: "orders", TriggerRevision: 2, DeliveryRecordID: 5, DeliveryID: delivery}}
		_, err := svc.executeResolvedVersion(ctx, "acme", "data", "dev", version, nil, &run, actor, source, nil, false, nil, pipelinerun.IncrementalRunOptions{}, nil)
		require.ErrorIs(t, err, authorization.ErrQueuedDelegationDenied)
		require.ErrorIs(t, err, ErrPipelineExecutionNotStarted)
		if delivery == "different" {
			require.Zero(t, txm.calls)
		}
	}
	require.Equal(t, 1, txm.calls, "matching delivery must still reject finalize-only authority at pin lookup")
	require.Zero(t, runtime.executeCalls)
}

func TestQueuedRunFailurePreservesUnreadableTimeline(t *testing.T) {
	t.Parallel()
	at := time.Now().UTC()
	args := jobs.PipelineRunExecutionArgs{OrganizationSlug: "acme", ProjectSlug: "data", EnvironmentSlug: "dev", PipelineSlug: "sync", RunSlug: "retry", AcceptedAt: at}
	for _, tc := range []struct {
		name          string
		row           *pipelineruns.PipelineRun
		readErr, want error
		writes        int
	}{
		{"read interrupted", nil, context.Canceled, context.Canceled, 0},
		{"malformed history", &pipelineruns.PipelineRun{Timeline: []byte("{")}, nil, xerror.Unexpected(), 0},
		{"empty history", &pipelineruns.PipelineRun{}, nil, context.DeadlineExceeded, 1},
		{"missing attempt", nil, pipelineruns.ErrRunNotFound, nil, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writes := 0
			repo := &fakeRunRepository{
				findRunBySlugFn: func(_ context.Context, _ postgres.DBTX, _, _, _ slug.Slug, run string) (*pipelineruns.PipelineRun, error) {
					require.Equal(t, args.RunSlug.String(), run)
					return tc.row, tc.readErr
				},
				completeRunFn: func(_ context.Context, _ postgres.DBTX, _, _, _ slug.Slug, run string, params *pipelineruns.CompleteRunParams) (*pipelineruns.PipelineRun, error) {
					writes++
					require.Equal(t, args.RunSlug.String(), run)
					require.Equal(t, "failed", params.Status)
					if tc.row == nil {
						return nil, pipelineruns.ErrRunNotFound
					}
					return nil, context.DeadlineExceeded
				},
			}
			svc := &service{runRepo: repo, txm: &recordingPipelineGitTxManager{}, executionClock: fixedClock{at: at}}
			err := svc.completeQueuedRunFailure(t.Context(), args, at, ErrPipelineExecutionFailed)
			require.ErrorIs(t, err, tc.want)
			require.Equal(t, tc.writes, writes)
		})
	}
}

func TestQueuedRunRejectsInvalidInputBeforeDeploymentLookup(t *testing.T) {
	t.Parallel()
	actor := model.UserEventActor("editor")
	store := &runtimeBoundaryPipelineStore{}
	svc := &service{admission: testAdmissionService(), runtime: &fakePipelineRuntime{}, pipelineStore: store}
	source := testRunSource(actor)
	_, err := svc.StartRun(t.Context(), "acme", "data", "dev", "sync", nil, nil, actor, source, map[string]any{"invalid key": "order"})
	require.ErrorIs(t, err, xerror.InvalidInput(xerror.PipelineRun))
	source.Summary = "  "
	_, err = svc.StartRun(t.Context(), "acme", "data", "dev", "sync", nil, nil, actor, source, nil)
	require.ErrorIs(t, err, xerror.InvalidInput(xerror.PipelineRun))
	require.Zero(t, store.findDeploymentCalls)
}

func TestQueuedRunSourceKeepsOnlyNamedManualInputs(t *testing.T) {
	t.Parallel()
	source := testRunSource(model.UserEventActor("editor"))
	source.EnvironmentSlug = "dev"
	source.ParameterKeys = []string{"order", "  ", " customer ", "order"}
	normalized, err := validateRunSourceSummary(source, false)
	require.NoError(t, err)
	require.Equal(t, []string{"customer", "order"}, normalized.ParameterKeys)
	source.Webhook = &pipelinerun.RunSourceWebhookSummary{DeliveryID: "order"}
	require.ErrorIs(t, validateWebhookRunSource(source, false), xerror.InvalidInput(xerror.PipelineRun))
}
