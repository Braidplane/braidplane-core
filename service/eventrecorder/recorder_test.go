package eventrecorder

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/must"
	"github.com/Braidplane/braidplane-core/pkg/reqctx"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/service/eventssvc"
)

type testEvent struct {
	record Record
}

func (e testEvent) EventRecord() (Record, error) {
	return e.record, nil
}

type fakeEventService struct {
	calls []eventssvc.CreateEventParams
}

func (f *fakeEventService) CreateEvent(
	_ context.Context,
	params eventssvc.CreateEventParams,
) (*model.Event, error) {
	f.calls = append(f.calls, params)
	return &model.Event{Slug: params.Slug}, nil
}

func TestRecorderMapsDomainEventRecordToCanonicalEvent(t *testing.T) {
	t.Parallel()

	events := &fakeEventService{}
	recorder := New(events)
	orgSlug := must.Slug("acme")
	actor := model.APIKeyEventActor(must.Slug("etl-worker"))

	_, err := recorder.Record(context.Background(), orgSlug, actor, testEvent{record: Record{
		SlugPrefix: must.Slug("evt-query-execute"),
		EntityType: model.EventEntityTypeQueryExecution,
		EntitySlug: must.Slug("daily-users-exec-001"),
		Action:     model.EventActionExecute,
		Metadata: map[string]any{
			"query_slug":       "daily-users",
			"data_source_slug": "warehouse",
			"status":           "success",
			"parameter_keys":   []string{"customer_id"},
			"row_count":        3,
		},
	}})
	require.NoError(t, err)
	require.Len(t, events.calls, 1)

	got := events.calls[0]
	require.NotEmpty(t, got.Slug)
	require.Equal(t, slug.Slug("acme"), got.OrgSlug)
	require.Equal(t, model.EventActorTypeAPIKey, got.ActorType)
	require.NotNil(t, got.ActorSlug)
	require.Equal(t, slug.Slug("etl-worker"), *got.ActorSlug)
	require.Equal(t, model.EventEntityTypeQueryExecution, got.EntityType)
	require.NotNil(t, got.EntitySlug)
	require.Equal(t, slug.Slug("daily-users-exec-001"), *got.EntitySlug)
	require.Equal(t, model.EventActionExecute, got.Action)
	require.Equal(t, map[string]any{
		"query_slug":       "daily-users",
		"data_source_slug": "warehouse",
		"status":           "success",
		"parameter_keys":   []string{"customer_id"},
		"row_count":        3,
	}, got.Metadata)
}

func TestRecorderRejectsNilEvent(t *testing.T) {
	t.Parallel()

	events := &fakeEventService{}
	recorder := New(events)

	_, err := recorder.Record(
		context.Background(),
		must.Slug("acme"),
		model.SystemEventActor(),
		nil,
	)
	require.Error(t, err)
	require.Empty(t, events.calls)
}

func TestParamsForMapsSecurityAuditContract(t *testing.T) {
	t.Parallel()

	params, err := ParamsFor(
		must.Slug("acme"),
		model.UserEventActor(must.Slug("alice")),
		testEvent{record: Record{
			SlugPrefix:    must.Slug("evt-api-key-rotate"),
			EventClass:    model.EventClassSecurityAudit,
			EntityType:    model.EventEntityTypeAPIKey,
			EntitySlug:    must.Slug("deploy-key"),
			Action:        model.EventActionRotate,
			SchemaVersion: model.CurrentEventSchemaVersion,
			Metadata:      map[string]any{"outcome": "succeeded"},
		}},
	)

	require.NoError(t, err)
	require.Equal(t, model.EventClassSecurityAudit, params.EventClass)
	require.Equal(t, model.CurrentEventSchemaVersion, params.SchemaVersion)
}

func TestProjectAttributionIsScopedAndDoesNotMutateMetadata(t *testing.T) {
	t.Parallel()
	events := &fakeEventService{}
	recorder := New(events)
	actor := model.UserEventActor("member")
	ctx := reqctx.WithMCPAudit(t.Context(), "acme", actor, "https://example.test/secret-canary")
	event := testEvent{record: Record{
		SlugPrefix: "evt-project-update", EntityType: model.EventEntityTypeProject, EntitySlug: "same",
		Action: model.EventActionUpdate, Metadata: map[string]any{"existing": true},
	}}
	for _, tc := range []struct {
		ctx   context.Context
		org   slug.Slug
		actor model.EventActor
	}{
		{ctx, "acme", actor},
		{t.Context(), "acme", actor},
		{ctx, "other", actor},
		{ctx, "acme", model.APIKeyEventActor("member")},
	} {
		_, err := recorder.Record(tc.ctx, tc.org, tc.actor, event)
		require.NoError(t, err)
	}
	require.Equal(t, "mcp", events.calls[0].Metadata["channel"])
	require.Regexp(t, "^[0-9a-f]{24}$", events.calls[0].Metadata["mcp_client_fingerprint"])
	require.Equal(t, true, events.calls[0].Metadata["existing"])
	for _, call := range events.calls[1:] {
		require.Equal(t, map[string]any{"existing": true}, call.Metadata)
	}
}
