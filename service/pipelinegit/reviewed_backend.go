package pipelinegit

import (
	"context"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

var ErrReviewedBackendExecutionStale = xerror.New(xerror.KindAlreadyExists, "REVIEWED_BACKEND_EXECUTION_STALE", "The reviewed project or GitHub connection changed before repository execution.")

// ReviewedBackendExecution carries the browser-reviewed revisions across isolated Git execution.
type ReviewedBackendExecution struct {
	Org                 slug.Slug  `json:"organization_slug"`
	Project             slug.Slug  `json:"project_slug,omitempty"`
	Source              slug.Slug  `json:"source_slug"`
	Credential          slug.Slug  `json:"credential_slug"`
	ProjectUpdatedAt    *time.Time `json:"project_updated_at,omitempty"`
	SourceUpdatedAt     time.Time  `json:"source_updated_at"`
	CredentialUpdatedAt time.Time  `json:"credential_updated_at"`
	ConnectionRevision  int64      `json:"connection_revision"`
}

type reviewedBackendExecutionKey struct{}

func WithReviewedBackendExecution(ctx context.Context, reviewed ReviewedBackendExecution) context.Context {
	return context.WithValue(ctx, reviewedBackendExecutionKey{}, reviewed)
}

func ReviewedBackendExecutionFromContext(ctx context.Context) *ReviewedBackendExecution {
	reviewed, ok := ctx.Value(reviewedBackendExecutionKey{}).(ReviewedBackendExecution)
	if !ok {
		return nil
	}
	return &reviewed
}
