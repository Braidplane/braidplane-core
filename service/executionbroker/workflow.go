package executionbroker

import (
	"context"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/postgres"
	requestrepo "github.com/Braidplane/braidplane-core/postgres/executionrequests"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
	wa "github.com/Braidplane/braidplane-core/service/workflowapproval"
)

// The executor has no tenant table privileges. Each dispatch or guarded
// retry requests a fresh decision from the runtime waiting for this request.
func (b *Broker) awaitWorkflowDecision(ctx context.Context, id, claim uuid.UUID) error {
	nonce := uuid.New()
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		status, err := postgres.InTx(ctx, b.txm, func(ctx context.Context, tx postgres.DBTX) (int32, error) {
			return requestrepo.New().WorkflowDispatchStatus(ctx, tx, id, claim, nonce)
		})
		if err != nil {
			return err
		}
		switch status {
		case 1:
			return nil
		case 0:
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-ticker.C:
			}
		default:
			return authorization.ErrQueuedAuthorityLost
		}
	}
}

// Only the submitting runtime can answer, using the original in-memory
// approval and the exact operation it sent in the encrypted envelope.
func (b *Broker) answerWorkflowCheck(ctx context.Context, id uuid.UUID, req queriessvc.ConnectorExecutionRequest) error {
	repo := requestrepo.New()
	nonce, err := postgres.InRead(ctx, b.txm, func(ctx context.Context, tx postgres.DBTX) (uuid.UUID, error) {
		return repo.PendingWorkflowDispatch(ctx, tx, req.OrganizationSlug, id)
	})
	if err != nil || nonce == uuid.Nil {
		return err
	}
	return b.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		// Hold the workflow decision lock through publication of the answer.
		allowed := wa.Bound(ctx) && providercall.HasCheck(ctx) && providercall.Check(ctx) == nil
		return repo.AnswerWorkflowDispatch(ctx, tx, req.OrganizationSlug, id, nonce, allowed)
	})
}
