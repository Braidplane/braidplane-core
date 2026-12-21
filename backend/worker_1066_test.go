package backend

import (
	"bytes"
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/riverqueue/river"
	"github.com/stretchr/testify/require"

	backendconfig "github.com/Braidplane/braidplane-core/config/backend"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/pipelineschedulesvc"
	"github.com/Braidplane/braidplane-core/service/runrecencysvc"
	"github.com/Braidplane/braidplane-core/service/worker"
)

func TestStartup1066QueueLimits(t *testing.T) {
	t.Parallel()
	cfg := backendconfig.WorkerConfig{
		PipelineGitMaxWorkers: 1, EmailMaxWorkers: 2, NotificationDeliveryMaxWorkers: 3,
		EventsMaxWorkers: 4, EventMaintenanceMaxWorkers: 5, PipelineScheduleMaxWorkers: 6,
		PipelineRetryMaxWorkers: 7, PipelineRunMaxWorkers: 8, DataSourceSchemaImportMaxWorkers: 9,
		ExecutionMaxWorkers: 10,
	}
	require.Equal(t, worker.QueueConcurrency{
		PipelineGit: 1, Email: 2, NotificationDelivery: 3, Events: 4, EventMaintenance: 5,
		PipelineSchedule: 6, PipelineRetry: 7, PipelineRun: 8, DataSourceSchemaImport: 9,
	}, backendWorkerQueueConcurrency(cfg))
	require.Equal(t, []string{"email", "events", "pipeline"}, riverQueueNames(map[string]river.QueueConfig{"pipeline": {}, "events": {}, "email": {}}))
}

type observerTx1066 struct{ scheduleErr, recencyErr error }

func (m observerTx1066) RunInTx(context.Context, func(context.Context, postgres.DBTX) error) error {
	return m.scheduleErr
}

func (m observerTx1066) RunRead(context.Context, func(context.Context, postgres.DBTX) error) error {
	return m.recencyErr
}

type observerExecutor1066 struct {
	pipelineschedulesvc.PipelineExecutor
}

func (observerExecutor1066) ReconcileInterruptedRuns(context.Context, time.Time) error { return nil }

func TestStartup1066ObserverReportsIndependentFailures(t *testing.T) {
	t.Parallel()
	tx := observerTx1066{xerror.Unexpected().Detail("schedule transaction failed"), context.DeadlineExceeded}
	var logs bytes.Buffer
	observer := recencyScheduleObserver{
		Service: pipelineschedulesvc.New(tx, nil, observerExecutor1066{}, nil, nil),
		recency: runrecencysvc.New(tx, struct{ runrecencysvc.Repository }{}, struct{ runrecencysvc.Notifications }{}),
		logger:  slog.New(slog.NewTextHandler(&logs, nil)),
	}
	result, err := observer.DispatchDueSchedules(t.Context(), time.Now())
	require.Zero(t, result)
	require.ErrorIs(t, err, tx.scheduleErr)
	require.NotErrorIs(t, err, tx.recencyErr)
	require.Contains(t, logs.String(), "successful-run recency evaluation failed")
}
