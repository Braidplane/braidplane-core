package executionbroker

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/connector/writegate"
	"github.com/Braidplane/braidplane-core/pkg/pipeline/postgresreceipt"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
)

func TestReceiptRequestScopeAndReply(t *testing.T) {
	digest := strings.Repeat("a", 64)
	p := receiptRequest{Kind: kindReceiptWrite, Nonce: uuid.New(), ReceiptClaim: ReceiptClaim{
		Organization: "tenant", Source: "reports", Step: "details", ClaimID: uuid.New(), Generation: 1,
		Pin:              postgresreceipt.Pin{Key: digest, Target: digest, Digest: digest},
		ConcurrencyLimit: 1, QueueCapacity: 1, QueueTimeout: time.Second,
	}}
	require.True(t, p.valid(kindReceiptWrite, "tenant"))
	require.False(t, p.valid(kindReceiptVerify, "tenant"))
	require.False(t, p.valid(kindReceiptWrite, "other"))
	ctx := t.Context()
	b := new(Broker)
	_, err := b.WritePostgresReceipt(ctx, p.ReceiptClaim)
	require.True(t, writegate.IsUndispatched(err))
	err = b.VerifyPostgresReceipt(ctx, p.ReceiptClaim)
	require.ErrorIs(t, err, postgresreceipt.ErrInvalid)
	require.False(t, writegate.IsUndispatched(err))

	r, _ := p.failure(writegate.MarkUndispatched(writegate.ErrPreparationFailed))
	_, err = p.reply(ctx, r, responseError(r))
	require.True(t, writegate.IsUndispatched(err))
	p.Nonce = uuid.New()
	_, err = p.reply(ctx, r, responseError(r))
	require.ErrorIs(t, err, writegate.ErrAcknowledgementUncertain)
	require.False(t, writegate.IsUndispatched(err))
	p.Kind = kindReceiptVerify
	r, _ = p.failure(writegate.MarkUndispatched(writegate.ErrPreparationFailed))
	require.False(t, r.UndispatchedWrite)
	_, err = p.reply(ctx, encryptedResponse{Receipt: &receiptResponse{Request: p}}, nil)
	require.Error(t, err)
}
