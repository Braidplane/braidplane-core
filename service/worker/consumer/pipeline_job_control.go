package consumer

import (
	"time"

	"github.com/riverqueue/river"

	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres/pipelineruns"
	"github.com/Braidplane/braidplane-core/service/pipelinesvc"
)

func pipelineJobControl(err error) error {
	// A deterministic retry can encounter a retired slug while enqueuing
	// its next attempt. Replaying this job can never recover that address.
	if xerror.Is(err, pipelineruns.ErrRunSlugReserved) {
		return xerror.Wrapf("cancel job for a removed run: %w", river.JobCancel(pipelineruns.ErrRunSlugReserved))
	}
	if xerror.Is(err, pipelinesvc.ErrExecutionPaused) || xerror.Is(err, pipelinesvc.ErrExecutionControlRevision) {
		return xerror.Wrapf("hold pipeline execution: %w", river.JobSnooze(30*time.Second))
	}
	return nil
}
