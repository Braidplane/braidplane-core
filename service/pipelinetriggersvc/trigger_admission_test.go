package pipelinetriggersvc

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/pipelinetriggers"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
)

func scheduleAdmissionUpdate() model.UpdatePipelineTrigger {
	in := validScheduleTriggerInput()
	return model.UpdatePipelineTrigger{
		Name:         in.Name,
		PipelineSlug: in.PipelineSlug, Type: in.Type,
		ScheduleConfig: in.ScheduleConfig,
		VersionPolicy:  in.VersionPolicy, RetryPolicy: in.RetryPolicy, Enabled: true,
	}
}

func TestTriggerAdmissionInvalidUpdateStopsBeforeTopologyLock(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		change func(*model.UpdatePipelineTrigger)
		want   string
	}{
		{"missing name", func(u *model.UpdatePipelineTrigger) { u.Name = "" }, "Name"},
		{"missing schedule", func(u *model.UpdatePipelineTrigger) { u.ScheduleConfig = nil }, "schedule config is required"},
		{"mixed schedule", func(u *model.UpdatePipelineTrigger) { u.WebhookConfig = &model.PipelineTriggerWebhookConfig{} }, "webhook config must be omitted"},
		{"missing webhook", func(u *model.UpdatePipelineTrigger) {
			u.Type = model.PipelineTriggerTypeWebhook
			u.ScheduleConfig = nil
		}, "webhook config is required"},
		{"mixed webhook", func(u *model.UpdatePipelineTrigger) {
			u.Type = model.PipelineTriggerTypeWebhook
			u.WebhookConfig = &model.PipelineTriggerWebhookConfig{}
		}, "schedule config must be omitted"},
		{"unknown type", func(u *model.UpdatePipelineTrigger) { u.Type = 99 }, "unsupported trigger type"},
		{"undeclared version mode", func(u *model.UpdatePipelineTrigger) { u.VersionPolicy.Mode = 99 }, "unsupported version_policy"},
		{"unsafe input", func(u *model.UpdatePipelineTrigger) { u.RuntimeInputKeys = []string{""} }, "input"},
		{"delay cap", func(u *model.UpdatePipelineTrigger) {
			u.RetryPolicy.BackoffStrategy = model.PipelineTriggerBackoffStrategyFixed
			u.RetryPolicy.InitialDelaySeconds = 10
			u.RetryPolicy.MaxDelaySeconds = 9
		}, "max_delay_seconds"},
		{"unsupported failure", func(u *model.UpdatePipelineTrigger) {
			u.RetryPolicy.RetryableFailureKinds = []model.PipelineTriggerRetryFailureKind{99}
		}, "unsupported retryable failure"},
		{"bad cron", func(u *model.UpdatePipelineTrigger) { u.ScheduleConfig.Cron = "invalid" }, "schedule cron"},
		{"unreviewable pin", func(u *model.UpdatePipelineTrigger) { u.ReviewedPin = &model.PipelineTriggerReviewedPin{} }, "reviewed pin requires"},
		{"unpinned artifact", func(u *model.UpdatePipelineTrigger) {
			u.ScheduleConfig = nil
			u.Type = model.PipelineTriggerTypeCompletion
			u.CompletionConfig = artifactAdmissionConfig()
		}, "artifact handoffs require"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &fakeTriggerRepository{}
			u := scheduleAdmissionUpdate()
			tc.change(&u)
			got, err := newTestService(repo).UpdatePipelineTrigger(t.Context(), "org", "project", "dev", "daily", u, model.SystemEventActor())
			require.Nil(t, got)
			require.ErrorContains(t, err, tc.want)
			require.Zero(t, repo.topologyLocks)
		})
	}
}

func artifactAdmissionConfig() *model.PipelineTriggerCompletionConfig {
	return &model.PipelineTriggerCompletionConfig{
		UpstreamPipelineSlug: "producer", Condition: model.PipelineCompletionConditionSuccess, ExecutionGrantEnabled: true,
		ArtifactHandoff: &model.PipelineArtifactHandoff{UpstreamSinkStepSlug: "send", DownstreamQueryStepSlug: "read"},
	}
}

func TestTriggerAdmissionWebhookMappings(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ name, pointer, key, want string }{
		{"missing slash", "order", "order", "json_pointer is invalid"},
		{"bad escape", "/order~2", "order", "json_pointer is invalid"},
		{"unknown key", "/order", "missing", "not declared"},
		{"duplicate root", "", "order", "json_pointer mappings must be unique"},
		{"duplicate key", "/order~1id", "payload", "runtime input mappings must be unique"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &fakeTriggerRepository{}
			in := validScheduleTriggerInput()
			in.Type = model.PipelineTriggerTypeWebhook
			in.ScheduleConfig = nil
			in.RuntimeInputKeys = []string{"payload", "order"}
			in.WebhookConfig = &model.PipelineTriggerWebhookConfig{InputMappings: []model.PipelineWebhookInputMapping{{RuntimeInputKey: "payload"}, {JSONPointer: tc.pointer, RuntimeInputKey: tc.key}}}
			svc := newTestService(repo)
			_, err := svc.CreatePipelineTrigger(t.Context(), "org", "project", "dev", in, model.SystemEventActor())
			require.ErrorContains(t, err, tc.want)
			require.False(t, repo.createCalled)
			u := model.UpdatePipelineTrigger{
				Name: in.Name, Type: in.Type,
				PipelineSlug:  in.PipelineSlug,
				VersionPolicy: in.VersionPolicy, RetryPolicy: in.RetryPolicy, RuntimeInputKeys: in.RuntimeInputKeys,
				WebhookConfig: in.WebhookConfig,
			}
			_, err = svc.UpdatePipelineTrigger(t.Context(), "org", "project", "dev", "hook", u, model.SystemEventActor())
			require.ErrorContains(t, err, tc.want)
			require.Zero(t, repo.topologyLocks)
		})
	}
}

func TestTriggerAdmissionPinnedTargetResolution(t *testing.T) {
	t.Parallel()
	failure := xerror.New(xerror.KindUnavailable, "TEST_VERSION_LOOKUP_UNAVAILABLE", "version lookup unavailable")
	for _, tc := range []struct {
		name                  string
		environment, pipeline bool
		lookup, want          error
	}{
		{"disabled environment", false, true, nil, ErrProjectEnvironmentNotFound},
		{"missing pipeline", true, false, nil, ErrPipelineNotFound},
		{"unknown version", true, true, pipelinetriggers.ErrPipelineVersionNotFound, ErrPipelineVersionNotFound},
		{"ambiguous prefix", true, true, pipelinetriggers.ErrPipelineVersionAmbiguous, ErrInvalidPipelineTriggerInput},
		{"lookup failed", true, true, failure, failure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &fakeTriggerRepository{
				projectEnvironmentEnabled: tc.environment, pipelineExists: tc.pipeline, pinnedVersionErr: tc.lookup,
				existing: &pipelinetriggers.PipelineTrigger{Type: model.PipelineTriggerTypeSchedule},
			}
			u := scheduleAdmissionUpdate()
			u.VersionPolicy = model.PipelineTriggerVersionPolicy{Mode: model.PipelineTriggerVersionPolicyModePinned, PinnedVersionHash: ptrString("abcdef12")}
			got, err := newTestService(repo).UpdatePipelineTrigger(t.Context(), "org", "project", "dev", "daily", u, model.SystemEventActor())
			require.Nil(t, got)
			require.ErrorIs(t, err, tc.want)
			if tc.lookup != nil {
				require.ErrorIs(t, err, tc.lookup)
			}
		})
	}
}

func TestTriggerAdmissionMissingTrigger(t *testing.T) {
	t.Parallel()
	repo := &fakeTriggerRepository{}
	svc := newTestService(repo)
	ctx := t.Context()
	actor := model.SystemEventActor()
	_, err := svc.GetPipelineTrigger(ctx, "org", "project", "dev", "gone")
	require.ErrorIs(t, err, ErrPipelineTriggerNotFound)
	_, err = svc.ListPipelineScheduleFires(ctx, "org", "project", "dev", "gone", model.ListRequest{})
	require.ErrorIs(t, err, ErrPipelineTriggerNotFound)
	_, err = svc.UpdatePipelineTrigger(ctx, "org", "project", "dev", "gone", scheduleAdmissionUpdate(), actor)
	require.ErrorIs(t, err, ErrPipelineTriggerNotFound)
	_, err = svc.RotatePipelineWebhookSecret(ctx, "org", "project", "dev", "gone", actor, nil)
	require.ErrorIs(t, err, ErrPipelineTriggerNotFound)
	require.ErrorIs(t, svc.DeletePipelineTrigger(ctx, "org", "project", "dev", "gone", actor), ErrPipelineTriggerNotFound)
	require.False(t, repo.deleteCalled)
}

func TestTriggerAdmissionWebhookRotationConflict(t *testing.T) {
	t.Parallel()
	repo := &fakeTriggerRepository{existing: &pipelinetriggers.PipelineTrigger{
		Type:          model.PipelineTriggerTypeWebhook,
		WebhookConfig: &model.PipelineTriggerWebhookConfig{ReceiverID: "receiver", EnabledKeyVersions: []int{1}},
	}}
	calls := 0
	conflict := &pgconn.PgError{Code: "40001"}
	svc := newTestServiceWithSecrets(repo, fakeWebhookSecrets{issueFn: func(context.Context, credentialssvc.PipelineWebhookSecretParams) (credentialssvc.IssuedPipelineWebhookSecret, error) {
		calls++
		return credentialssvc.IssuedPipelineWebhookSecret{}, conflict
	}})
	etag := WebhookSecretRotationETag(toModelTrigger(repo.existing))
	repo.existing.Revision++
	rotate := func() (model.PipelineWebhookSecret, error) {
		return svc.RotatePipelineWebhookSecret(t.Context(), "org", "project", "dev", "hook", model.SystemEventActor(), &etag)
	}
	secret, err := rotate()
	require.ErrorIs(t, err, ErrWebhookSecretRotationChanged)
	require.Zero(t, secret)
	require.Zero(t, calls)
	etag = WebhookSecretRotationETag(toModelTrigger(repo.existing))
	secret, err = rotate()
	require.ErrorIs(t, err, ErrWebhookSecretRotationChanged)
	require.ErrorIs(t, err, conflict)
	require.Zero(t, secret)
	require.Equal(t, 1, calls)
	require.Empty(t, WebhookSecretRotationETag(&model.PipelineTrigger{Type: model.PipelineTriggerTypeSchedule}))
}

type admissionReadFailure struct {
	*fakeTriggerRepository
	err error
}

func (r admissionReadFailure) ListPipelineTriggers(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, model.PipelineTriggerListRequest) ([]*pipelinetriggers.PipelineTrigger, error) {
	return nil, r.err
}

func (r admissionReadFailure) ListUpcomingSchedulePreflights(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, slug.Slug) ([]*model.PipelineSchedulePreflight, error) {
	return nil, r.err
}

func (r admissionReadFailure) LockPipelineTriggerTopology(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug) (bool, error) {
	return false, r.err
}

func TestTriggerAdmissionRepositoryUnavailable(t *testing.T) {
	t.Parallel()
	repo := admissionReadFailure{&fakeTriggerRepository{existing: &pipelinetriggers.PipelineTrigger{
		Enabled:        true,
		ScheduleConfig: &model.PipelineTriggerScheduleConfig{PreflightLeadTime: 1},
	}}, xerror.New(xerror.KindUnavailable, "TEST_UNAVAILABLE", "unavailable")}
	svc := &service{txm: testutil.FakeTransactionManager{}, repo: repo, completionTriggersEnabled: true}
	ctx := t.Context()
	actor := model.SystemEventActor()
	_, err := svc.ListPipelineTriggers(ctx, "org", "project", "dev", model.PipelineTriggerListRequest{})
	require.ErrorIs(t, err, repo.err)
	_, err = svc.ListPipelineScheduleFires(ctx, "org", "project", "dev", "daily", model.ListRequest{})
	require.ErrorIs(t, err, repo.err)
	_, err = svc.UpdatePipelineTrigger(ctx, "org", "project", "dev", "daily", scheduleAdmissionUpdate(), actor)
	require.ErrorIs(t, err, repo.err)
	_, err = svc.RotatePipelineWebhookSecret(ctx, "org", "project", "dev", "hook", actor, nil)
	require.ErrorIs(t, err, repo.err)
	require.ErrorIs(t, svc.DeletePipelineTrigger(ctx, "org", "project", "dev", "daily", actor), repo.err)
	require.False(t, repo.deleteCalled)
	require.ErrorIs(t, svc.validateCompletionTarget(ctx, nil, "org", "project", "dev", "daily", "child", true, artifactAdmissionConfig()), repo.err)
}

func TestTriggerAdmissionDelegatedConsent(t *testing.T) {
	t.Parallel()
	ctx := authorization.WithDelegatedPrincipal(t.Context(), authorization.DelegatedPrincipal{Organization: "org", User: "author"}, nil, func(context.Context, postgres.DBTX) error { return nil })
	svc := &service{}
	u := scheduleAdmissionUpdate()
	u.ReviewedPin = &model.PipelineTriggerReviewedPin{}
	u.VersionPolicy = model.PipelineTriggerVersionPolicy{Mode: model.PipelineTriggerVersionPolicyModePinned, PinnedVersionHash: ptrString("abcdef12")}
	_, err := svc.UpdatePipelineTrigger(ctx, "org", "project", "dev", "daily", u, model.UserEventActor("author"))
	require.ErrorIs(t, err, ErrDelegatedTriggerActivation)
	_, err = svc.UpdatePipelineTrigger(ctx, "org", "project", "dev", "child", model.UpdatePipelineTrigger{Type: model.PipelineTriggerTypeCompletion, Enabled: true}, model.UserEventActor("author"))
	require.ErrorIs(t, err, ErrDelegatedTriggerActivation)
	for _, trigger := range []model.PipelineTrigger{
		{Type: model.PipelineTriggerTypeSchedule, Enabled: true},
		{Type: model.PipelineTriggerTypeSchedule, Enabled: true, ScheduleConfig: &model.PipelineTriggerScheduleConfig{PreflightLeadTime: 1}},
		{Type: model.PipelineTriggerTypeCompletion, Enabled: true, CompletionConfig: &model.PipelineTriggerCompletionConfig{}},
		{Type: model.PipelineTriggerTypeUnknown, Enabled: true},
	} {
		require.ErrorIs(t, svc.bindDelegatedTrigger(ctx, nil, "org", "project", "dev", &trigger, "updatePipelineTrigger", nil), ErrDelegatedTriggerActivation)
	}
}

func TestTriggerAuditRejectsInvalidEvents(t *testing.T) {
	t.Parallel()
	event := pipelineTriggerEvent{projectSlug: "project", environmentSlug: "dev", trigger: &model.PipelineTrigger{Slug: "daily"}}
	_, err := event.EventRecord()
	require.ErrorContains(t, err, "unsupported pipeline trigger event action")
	event.action = model.EventActionUpdate
	event.trigger.Slug = "invalid slug"
	_, err = event.EventRecord()
	require.ErrorContains(t, err, "build pipeline trigger entity slug")
	event.trigger = nil
	_, err = event.EventRecord()
	require.ErrorContains(t, err, "requires trigger")
	svc := &service{}
	err = svc.recordPipelineTriggerEvent(t.Context(), nil, "org", "project", "dev", model.SystemEventActor(), nil, model.EventActionUpdate)
	require.ErrorContains(t, err, "requires trigger")
}

type admissionTargetFailure struct {
	*fakeTriggerRepository
	failedPipeline                                       slug.Slug
	environmentErr, pipelineErr, deploymentErr, edgesErr error
}

func (r admissionTargetFailure) ProjectEnvironmentEnabled(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug) (bool, error) {
	return r.environmentErr == nil, r.environmentErr
}

func (r admissionTargetFailure) PipelineExists(_ context.Context, _ postgres.DBTX, _, _, pipeline slug.Slug) (bool, error) {
	if pipeline == r.failedPipeline && r.pipelineErr != nil {
		return false, r.pipelineErr
	}
	return true, nil
}

func (r admissionTargetFailure) DeploymentExists(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (bool, error) {
	return r.deploymentErr == nil, r.deploymentErr
}

func (r admissionTargetFailure) ListPipelineCompletionEdges(context.Context, postgres.DBTX, slug.Slug, slug.Slug, slug.Slug) ([]pipelinetriggers.CompletionEdge, error) {
	return nil, r.edgesErr
}

func TestTriggerAdmissionTargetLookupFailure(t *testing.T) {
	t.Parallel()
	failure := xerror.New(xerror.KindUnavailable, "TEST_TARGET_LOOKUP_FAILED", "target lookup failed")
	for name, repo := range map[string]admissionTargetFailure{
		"environment":      {environmentErr: failure},
		"pipeline":         {failedPipeline: "sync-users", pipelineErr: failure},
		"upstream":         {failedPipeline: "source", pipelineErr: failure},
		"deployment":       {deploymentErr: failure},
		"completion graph": {edgesErr: failure},
	} {
		t.Run(name, func(t *testing.T) {
			u := scheduleAdmissionUpdate()
			if repo.edgesErr != nil || repo.failedPipeline == "source" {
				u.Type = model.PipelineTriggerTypeCompletion
				u.CompletionConfig = &model.PipelineTriggerCompletionConfig{UpstreamPipelineSlug: "source", Condition: model.PipelineCompletionConditionSuccess}
				u.ScheduleConfig = nil
			}
			repo.fakeTriggerRepository = &fakeTriggerRepository{existing: &pipelinetriggers.PipelineTrigger{Type: u.Type}}
			svc := &service{repo: repo, completionTriggersEnabled: true, txm: testutil.FakeTransactionManager{}}
			got, err := svc.UpdatePipelineTrigger(t.Context(), "org", "project", "dev", "daily", u, model.SystemEventActor())
			require.Nil(t, got)
			require.ErrorIs(t, err, failure)
		})
	}
}
