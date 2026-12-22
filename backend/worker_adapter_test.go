package backend

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	backendconfig "github.com/Braidplane/braidplane-core/config/backend"
	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/clock"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/queue"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/eventrecorder"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
	"github.com/Braidplane/braidplane-core/service/worker/producer"
)

type unavailableWorkerIdentityStore struct{ postgres.TransactionManager }

func (unavailableWorkerIdentityStore) RunRead(context.Context, func(context.Context, postgres.DBTX) error) error {
	return context.DeadlineExceeded
}

func TestWorkerConnectorRequiresBoundIdentityBeforeTokenAccess(t *testing.T) {
	cfg := &backendconfig.Config{}
	cfg.Snowflake.WIFSocketPath = filepath.Join(t.TempDir(), "unused.sock")
	cfg.Snowflake.WIFIssuer = "https://issuer.example.test"
	lookup := unavailableWorkerIdentityStore{}
	factory := NewConnectorFactory(cfg, lookup)
	connect := func(ctx context.Context) error {
		c, err := factory(ctx, model.DataSourceTypeSnowflake, []byte(`{"account":"warehouse"}`), []byte(`{"auth_type":"workload_identity"}`))
		require.Nil(t, c)
		return err
	}
	require.ErrorContains(t, connect(t.Context()), "workload identity claims are invalid")
	err := connect(connector.WithDataSourceIdentity(t.Context(), "tenant", "source"))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorContains(t, err, "workload identity is not ready")
}

type workerEventQueue struct {
	requests []queue.EnqueueRequest
	failure  error
}

func (q *workerEventQueue) EnqueueTx(_ context.Context, _ postgres.DBTX, r queue.EnqueueRequest) (queue.QueuedJob, error) {
	q.requests = append(q.requests, r)
	return queue.QueuedJob{}, q.failure
}

type workerAuditEvent struct{}

func (workerAuditEvent) EventRecord() (eventrecorder.Record, error) {
	return eventrecorder.Record{
		SlugPrefix: "evt-api-key-rotate", EventClass: model.EventClassSecurityAudit,
		EntityType: model.EventEntityTypeAPIKey, EntitySlug: "deployment",
		Action: model.EventActionRotate, SchemaVersion: model.CurrentEventSchemaVersion,
	}, nil
}

func TestWorkerNotificationAdapterPropagatesRequiredQueueFailure(t *testing.T) {
	q := &workerEventQueue{failure: xerror.Unexpected().Detail("queue unavailable")}
	events, err := producer.NewEventProducer(q, clock.New())
	require.NoError(t, err)
	adapter := notificationLifecycleEventProducer(events)
	actor := model.UserEventActor("owner")
	adapter.EnqueueRecord(t.Context(), nil, "tenant", actor, workerAuditEvent{})
	require.ErrorIs(t, adapter.EnqueueRequired(t.Context(), nil, "tenant", actor, workerAuditEvent{}), q.failure)
	require.Len(t, q.requests, 2)
	for _, r := range q.requests {
		require.Equal(t, jobs.EventsQueue, r.Queue)
		args, ok := r.Args.(jobs.EventRecordArgs)
		require.True(t, ok)
		require.Equal(t, "tenant", args.OrgSlug.String())
		require.Equal(t, model.EventClassSecurityAudit, args.EventClass)
	}
}
