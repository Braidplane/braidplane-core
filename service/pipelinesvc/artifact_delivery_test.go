package pipelinesvc

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/pkg/pipeline/run"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/executionbroker"
	"github.com/Braidplane/braidplane-core/service/pipelineruntime"
)

func TestDelegatedArtifactWritesRequireQueuedAuthority(t *testing.T) {
	t.Parallel()
	ctx := authorization.WithQueuedPublication(t.Context(), authorization.QueuedPublication{})
	ledger := sinkEffectLedgerService{}
	req := executionbroker.FTPArtifactRequest{}
	req.CredentialReference = "fixture/2026-01-01T12:00:00Z"
	input := &pipelineruntime.SinkRuntimeInput{OperationRevision: "2026-01-01T12:00:00Z"}
	require.ErrorIs(t, ledger.beginFTPArtifact(ctx, input, run.SinkEffectAttempt{}, req), authorization.ErrQueuedDelegationDenied)
	require.ErrorIs(t, ledger.confirmFTPArtifact(ctx, "tenant", req), authorization.ErrQueuedDelegationDenied)
}
