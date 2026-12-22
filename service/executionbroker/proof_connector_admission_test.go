package executionbroker

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/proofevidence"
	"github.com/stretchr/testify/require"
)

func TestProofDispatchRequiresEnabledConnectorAndCurrentGrant(t *testing.T) {
	request := proofRequest(t)
	b := &Broker{registry: &connector.Registry{}}
	_, err := request.Grant()
	require.NoError(t, err)
	_, err = b.ObserveProof(t.Context(), request)
	require.ErrorIs(t, err, proofevidence.ErrAuthorizationDenied)
	data, err := json.Marshal(request)
	require.NoError(t, err)
	// Prevent provider contact even if worker admission regresses.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	reply, success := processProofMetadata(ctx, request.Request.OrganizationSlug.String(), data, time.Now(), b.registry)
	require.False(t, success)
	require.Equal(t, errorCodeInvalidRequest, reply.ErrorCode)
	b.registry = nil
	request.Credential.Version = "rotated"
	_, err = b.ObserveProof(t.Context(), request)
	require.ErrorIs(t, err, proofevidence.ErrAuthorizationDenied)
}
