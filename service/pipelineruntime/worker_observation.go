package pipelineruntime

import (
	"context"
	"sync"
	"time"

	pipelinerun "github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

func (r *Runner) observeWorker(ctx context.Context, req RunRequest, lastSuccess time.Time, interval time.Duration, runRowWrites *sync.Mutex) (context.Context, func() error, context.CancelFunc) {
	executionCtx, cancelExecution := context.WithCancelCause(ctx)
	observationCtx, cancelObservation := context.WithCancel(executionCtx)
	done := make(chan error, 1)
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-observationCtx.Done():
				done <- nil
				return
			case <-ticker.C:
				runRowWrites.Lock()
				if observationCtx.Err() != nil {
					runRowWrites.Unlock()
					done <- nil
					return
				}
				writeCtx, cancel := context.WithTimeout(observationCtx, interval)
				err := r.store.ObserveWorker(writeCtx, req.OrgSlug, req.ProjectSlug, req.EnvironmentSlug, req.RunSlug, r.clock.Now().UTC())
				cancel()
				runRowWrites.Unlock()
				if err == nil {
					lastSuccess = r.clock.Now()
					continue
				}
				if observationCtx.Err() != nil {
					done <- nil
					return
				}
				if !xerror.Is(err, pipelinerun.ErrTimelineNotFound) && r.clock.Now().Sub(lastSuccess) < pipelinerun.WorkerObservationStaleAfter {
					continue
				}
				// Ownership loss is immediate; transient reporting failures get one stale window.
				err = errCheckPersistence.With(err)
				cancelExecution(err)
				done <- err
				return
			}
		}
	}()
	stop := sync.OnceValue(func() error {
		cancelObservation()
		return <-done
	})
	return executionCtx, stop, func() { cancelExecution(nil) }
}
