package workflowusesvc

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/slug"
)

// Delivery is metadata for trusted queue storage. Keep the payload separate.
// Retries must preserve this value and the oldest input's creation time.
type Delivery struct {
	Organization slug.Slug
	Workflow     slug.Slug
	Origin       Copy
	Grant        Grant
}

// Enqueue checks the intended delivery before inserting the job. The producer
// must use the transaction in ctx and preserve the original decision.
func (s *Service) Enqueue(ctx context.Context, job Delivery, insert func(context.Context, Delivery) error) error {
	if insert == nil || (job.Grant.Action != Deliver && job.Grant.Action != Export) {
		return denied()
	}
	return s.Use(ctx, job.Organization, job.Workflow, job.Grant, job.Origin, func(ctx context.Context) error { return insert(ctx, job) })
}

// Dispatch checks the worker's resolved target against the original job.
// Even another approved recipient or destination cannot replace the original.
func (s *Service) Dispatch(ctx context.Context, job Delivery, resolved Grant, send func(context.Context, Grant) error) error {
	if send == nil || job.Grant != resolved || (resolved.Action != Deliver && resolved.Action != Export) {
		return denied()
	}
	return s.Use(ctx, job.Organization, job.Workflow, resolved, job.Origin, func(ctx context.Context) error { return send(ctx, resolved) })
}
