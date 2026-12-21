package executionbroker

import (
	"context"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/postgres"
	requestrepo "github.com/Braidplane/braidplane-core/postgres/executionrequests"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/queriessvc"
)

// A remote queue cannot retain the live caller's provider checks.
func (b *Broker) SupportsApplicationReads() bool { return b.runtimePool != nil && b.admission != nil }

// Create and claim atomically. If the shared source limit or an older queued
// request prevents immediate admission, roll back without leaving work that
// another worker could pick up. Only a marker crosses the storage boundary.
func (b *Broker) claimApplication(ctx context.Context, r queriessvc.ConnectorExecutionRequest) (requestrepo.Request, error) {
	denied := authorization.ErrApplicationUnavailable
	deadline, ok := ctx.Deadline()
	if !ok || r.ConcurrencyQueueTimeout <= 0 {
		return requestrepo.Request{}, denied
	}
	queueDeadline := time.Now().Add(r.ConcurrencyQueueTimeout)
	marker, err := b.cipher.Encrypt([]byte(`{"application":true}`))
	if err != nil {
		return requestrepo.Request{}, denied
	}
	request := requestrepo.Request{
		ID: uuid.New(), OrganizationSlug: r.OrganizationSlug.String(), DataSourceSlug: r.DataSourceSlug.String(), Kind: kindQuery,
		RequestCiphertext: marker, DeadlineAt: deadline, QueueDeadlineAt: &queueDeadline,
		ConcurrencyLimit: r.ConcurrencyLimit, QueueCapacity: r.ConcurrencyQueueLimit,
	}
	return postgres.InTx(ctx, b.txm, func(ctx context.Context, tx postgres.DBTX) (requestrepo.Request, error) {
		if err := b.repo.Create(ctx, tx, request, deadline.Add(requestRetention)); err != nil {
			return requestrepo.Request{}, denied
		}
		claim, found, err := b.repo.Claim(ctx, tx, request.ID)
		if err != nil || !found || claim.State != requestrepo.StateRunning || claim.ID != request.ID || claim.ClaimToken == uuid.Nil {
			return requestrepo.Request{}, denied
		}
		return claim, nil
	})
}

func (b *Broker) executeApplicationRead(ctx context.Context, r queriessvc.ConnectorExecutionRequest) (*result.ExecutionResult, error) {
	denied := authorization.ErrApplicationUnavailable
	if !b.SupportsApplicationReads() || !r.IsApplicationRead() || !providercall.HasCheck(ctx) || !r.Limits.ReadOnly ||
		r.DataSourceType != model.DataSourceTypePostgres || r.SinkExecution || r.CredentialReference == "" ||
		r.CredentialVersion != r.CredentialReference || b.checkConnectorExecution(r) != nil || providercall.Check(ctx) != nil {
		return nil, denied
	}
	// The entire read must finish within the initial 30-second broker lease.
	ctx, stop := context.WithTimeout(ctx, min(10*time.Second, b.requestTimeout))
	defer stop()
	claim, err := b.claimApplication(ctx, r)
	if err != nil {
		return nil, denied
	}
	ctx = providercall.WithAdditionalCheck(ctx, func(child context.Context) error {
		return b.checkStandardConnectorDispatch(child, claim.ID, claim.ClaimToken, r)
	})
	var rows *result.ExecutionResult
	err = b.admission.WithOperation(ctx, r.OrganizationSlug, r.DataSourceSlug, func(child context.Context) error {
		if providercall.Check(child) != nil {
			return denied
		}
		var execErr error
		rows, execErr = b.executeConnector(child, claim.ID, claim.ClaimToken, r)
		return execErr
	})
	success := err == nil && rows != nil && rows.Error() == nil && ctx.Err() == nil && providercall.Check(ctx) == nil
	finish, cancel := context.WithTimeout(postgres.WithoutTransactionChecks(context.WithoutCancel(ctx)), 2*time.Second)
	defer cancel()
	if err := b.finish(finish, claim.ID, claim.ClaimToken, encryptedResponse{}, success); err != nil || !success {
		return nil, denied
	}
	return rows, nil
}
