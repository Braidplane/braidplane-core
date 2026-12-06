package e2e

import (
	"context"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/proofreceipts"
)

func newTestProofLinks() proofreceipts.LifecycleRepository { return proofreceipts.New() }

// scheduleProofLinks lets the fixture revoke the grant after reading a matching link.
type scheduleProofLinks struct {
	proofreceipts.LifecycleRepository
	beforeLink   func(context.Context) (*proofreceipts.LifecycleLink, error)
	linkAttempts int
}

func (links *scheduleProofLinks) FindDeploymentLink(ctx context.Context, db postgres.DBTX, org, project, environment, pipeline slug.Slug) (*proofreceipts.LifecycleLink, error) {
	if links.beforeLink != nil {
		return links.beforeLink(ctx)
	}
	return links.LifecycleRepository.FindDeploymentLink(ctx, db, org, project, environment, pipeline)
}

func (links *scheduleProofLinks) LinkRun(ctx context.Context, db postgres.DBTX, org, project, environment, run slug.Slug, deploymentID int64, identifier string, at time.Time) (*proofreceipts.LifecycleLink, error) {
	links.linkAttempts++
	return links.LifecycleRepository.LinkRun(ctx, db, org, project, environment, run, deploymentID, identifier, at)
}
