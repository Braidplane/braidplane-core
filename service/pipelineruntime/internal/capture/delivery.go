package capture

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/postgrescapture"
)

// Delivery stays in memory and never enters a run result, timeline or replay.
// The caller owns the reader until the terminal transaction commits.
type Delivery struct {
	Reader  Reader
	Batch   Batch
	RunSlug string
	Step    slug.Slug
}

// Commit joins the transaction that just wrote this run. Verify the stored
// scope, including the version on a previously queued run.
func (d Delivery) Commit(ctx context.Context, run postgrescapture.Run) error {
	if d.Reader.store == nil || !postgres.HasTransaction(ctx) || d.RunSlug == "" || d.RunSlug != run.Slug || d.Step != run.Step {
		return errCapture
	}
	return d.Reader.store.txm.RunInTx(ctx, func(ctx context.Context, db postgres.DBTX) error {
		if err := postgrescapture.VerifyRun(ctx, db, d.Reader.key, run); err != nil {
			return err
		}
		return d.Reader.Complete(ctx, d.Batch)
	})
}
