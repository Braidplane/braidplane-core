package executionbroker

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Braidplane/braidplane-core/connector"
	"github.com/Braidplane/braidplane-core/pkg/crypto"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/executiondelivery"
	"github.com/Braidplane/braidplane-core/pkg/testutil"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	requestrepo "github.com/Braidplane/braidplane-core/postgres/executionrequests"
)

type claimJournal struct {
	*fakeRequestRepo
	providerCalls                int
	providerStarted              chan struct{}
	lostLease, completionFailure error
	completedID, completedToken  uuid.UUID
	attemptedSuccess             bool
}

func (j *claimJournal) Heartbeat(ctx context.Context, _ postgres.DBTX, id, token uuid.UUID) (bool, error) {
	if id != j.request.ID || token != j.request.ClaimToken {
		return false, xerror.Wrapf("unexpected heartbeat identity")
	}
	if j.heartbeatCalls.Add(1) > 1 {
		if j.providerStarted != nil {
			select {
			case <-j.providerStarted:
			case <-ctx.Done():
				return false, ctx.Err()
			}
		}
		return false, j.lostLease
	}
	return false, nil
}

func (j *claimJournal) Complete(ctx context.Context, db postgres.DBTX, id, token uuid.UUID, data []byte, success bool) error {
	j.completedID, j.completedToken, j.attemptedSuccess = id, token, success
	if j.completionFailure != nil {
		j.completeCalls.Add(1)
		return j.completionFailure
	}
	return j.fakeRequestRepo.Complete(ctx, db, id, token, data, success)
}

func newClaimProcessor(t *testing.T, kind string, plain []byte) (*Broker, *claimJournal) {
	t.Helper()
	cipher, err := crypto.NewAES256(make([]byte, 32))
	require.NoError(t, err)
	j := &claimJournal{fakeRequestRepo: &fakeRequestRepo{request: requestrepo.Request{
		ID: uuid.New(), ClaimToken: uuid.New(), Kind: kind, State: requestrepo.StateRunning,
		DeadlineAt: time.Now().Add(10 * time.Second), RequestCiphertext: mustEncrypt(t, cipher, plain),
	}}}
	b := &Broker{
		txm: fakeTXM{}, repo: j, cipher: cipher, heartbeatEvery: time.Hour, admission: testutil.FakeOperationAdmission{},
		factory: func(context.Context, model.DataSourceType, []byte, []byte) (connector.Connector, error) {
			j.providerCalls++
			return &testutil.FakeSQLConnector{}, nil
		},
	}
	configureTestProcessor(t, b)
	return b, j
}

func TestClaimedConnectionLosesLeaseDuringProviderCall(t *testing.T) {
	t.Parallel()
	b, j := newClaimProcessor(t, kindConnectionTest, []byte(`{"data_source_type":"postgres"}`))
	j.lostLease = xerror.Wrapf("claim replaced")
	b.heartbeatEvery = time.Millisecond
	j.providerStarted = make(chan struct{})
	conn := &blockingConnector{}
	b.factory = func(context.Context, model.DataSourceType, []byte, []byte) (connector.Connector, error) {
		j.providerCalls++
		close(j.providerStarted)
		return conn, nil
	}
	outcome, err := b.Process(t.Context(), j.request.ID)
	require.ErrorIs(t, err, j.lostLease)
	require.Zero(t, outcome)
	require.True(t, conn.cancelled.Load())
	require.Equal(t, 1, j.providerCalls)
	require.EqualValues(t, 2, j.heartbeatCalls.Load())
	require.Zero(t, j.completeCalls.Load())
	require.Empty(t, j.request.ResultCiphertext)
}

type refusedEnvelopeEncryption struct {
	crypto.AES256
	failure error
}

func (c refusedEnvelopeEncryption) Encrypt([]byte) ([]byte, error) { return nil, c.failure }

func TestClaimedConnectionCannotPublishResult(t *testing.T) {
	t.Parallel()
	for _, stage := range []string{"encryption", "completion"} {
		t.Run(stage, func(t *testing.T) {
			b, j := newClaimProcessor(t, kindConnectionTest, []byte(`{"data_source_type":"postgres"}`))
			failure := xerror.Wrapf("result publication refused")
			if stage == "completion" {
				j.completionFailure = failure
			} else {
				b.cipher = refusedEnvelopeEncryption{b.cipher, failure}
			}
			outcome, err := b.Process(t.Context(), j.request.ID)
			require.ErrorIs(t, err, failure)
			require.Zero(t, outcome)
			require.EqualValues(t, 1, j.claimCalls.Load())
			require.Equal(t, 1, j.providerCalls)
			require.Equal(t, requestrepo.StateRunning, j.request.State)
			require.Empty(t, j.request.ResultCiphertext)
			if stage == "completion" {
				require.EqualValues(t, 1, j.completeCalls.Load())
				require.Equal(t, j.request.ID, j.completedID)
				require.Equal(t, j.request.ClaimToken, j.completedToken)
				require.True(t, j.attemptedSuccess)
			} else {
				require.Zero(t, j.completeCalls.Load())
			}
		})
	}
}

func TestUnclaimedRunningDeliveryRequiresLiveLease(t *testing.T) {
	t.Parallel()
	now := time.Now()
	for _, lease := range []*time.Time{nil, &now} {
		b, j := newClaimProcessor(t, kindConnectionTest, []byte("{}"))
		found := false
		j.claimFound = &found
		j.request.LeaseExpiresAt = lease
		j.deliverySnapshot = requestrepo.DeliverySnapshot{Request: j.request, ObservedAt: now}
		outcome, err := b.Process(t.Context(), j.request.ID)
		require.Error(t, err)
		require.Zero(t, outcome)
		require.EqualValues(t, 1, j.claimCalls.Load())
		require.Zero(t, j.heartbeatCalls.Load())
		require.Zero(t, j.providerCalls)
		require.Zero(t, j.completeCalls.Load())
	}
}

func requireClaimRejection(t *testing.T, b *Broker, j *claimJournal, code string) {
	t.Helper()
	outcome, err := b.Process(t.Context(), j.request.ID)
	require.NoError(t, err)
	require.Equal(t, executiondelivery.ProcessDone, outcome.Disposition)
	require.Zero(t, j.providerCalls)
	require.EqualValues(t, 1, j.completeCalls.Load())
	require.Equal(t, j.request.ID, j.completedID)
	require.Equal(t, j.request.ClaimToken, j.completedToken)
	require.Equal(t, requestrepo.StateFailed, j.request.State)
	plain, err := b.cipher.Decrypt(j.request.ResultCiphertext)
	require.NoError(t, err)
	var response encryptedResponse
	require.NoError(t, json.Unmarshal(plain, &response))
	require.Equal(t, code, response.ErrorCode)
	require.Nil(t, response.Result)
}

func TestClaimedEnvelopeRefusesIncompatibleOperation(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ reason, kind, plain string }{
		{"missing observation times", kindProofMetadata, "{}"},
		{"malformed source type", kindConnectionTest, `{"data_source_type":[]}`},
		{"malformed limits", kindQuery, `{"limits":[]}`},
		{"reconcile without preparation", kindQuery, `{"reconcile_only":true}`},
		{"missing response budget", kindQuery, "{}"},
		{"invalid file reference", kindQuery, `{"parameters":{"file":{}},"runtime_parameter_files":{"file":{}},"limits":{"MaxResponseBytes":16,"MaxFileBytes":16}}`},
		{"conflicting file and byte parameters", kindQuery, `{"parameters":{"file":{}},"runtime_parameter_files":{"file":{}},"runtime_parameter_bytes":{"file":""},"limits":{"MaxResponseBytes":16}}`},
		{"missing byte budget", kindQuery, `{"parameters":{"input":{}},"runtime_parameter_bytes":{"input":"YQ=="}}`},
		{"missing S3 sink", kindPrepareS3Write, `{"limits":{"MaxResponseBytes":32}}`},
		{"missing delegated schema job", kindDelegatedSchema, "{}"},
		{"malformed transform", kindTransform, "["},
		{"malformed write", kindGitWrite, "["},
		{"malformed delete", kindGitDelete, "["},
		{"malformed proposal", kindGitProposal, "["},
		{"missing refresh job", kindDelegatedProposalRefresh, "{}"},
		{"missing backend review", kindReviewedBackendBootstrap, "{}"},
		{"malformed cleanup", kindDelegatedProjectGitCleanup, "["},
		{"missing source binding", kindDelegatedProjectGitSource, "{}"},
		{"missing branch binding", kindDelegatedGitBranchList, "{}"},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			b, j := newClaimProcessor(t, tc.kind, []byte(tc.plain))
			requireClaimRejection(t, b, j, errorCodeInvalidRequest)
		})
	}
}

func TestClaimedOperationRequiresEnabledConnector(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{kindConnectionTest, kindSchema, kindGitWrite, kindQuery} {
		t.Run(kind, func(t *testing.T) {
			b, j := newClaimProcessor(t, kind, []byte(`{"data_source_type":"postgres","auth":{"data_source_type":"github"}}`))
			b.registry = &connector.Registry{}
			requireClaimRejection(t, b, j, connectorUnavailableCode)
		})
	}
}

func TestClaimedGitMutationFailsWithMissingCredentials(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{kindGitWrite, kindGitDelete} {
		t.Run(kind, func(t *testing.T) {
			b, j := newClaimProcessor(t, kind, []byte("{}"))
			requireClaimRejection(t, b, j, errorCodeGitFailed)
		})
	}
}

type refusedDeliveryLookup struct {
	*fakeRequestRepo
	claimFailure, snapshotFailure error
}

func (r refusedDeliveryLookup) Claim(context.Context, postgres.DBTX, uuid.UUID) (requestrepo.Request, bool, error) {
	r.claimCalls.Add(1)
	return requestrepo.Request{}, false, r.claimFailure
}

func (r refusedDeliveryLookup) FindForDelivery(context.Context, postgres.DBTX, uuid.UUID) (requestrepo.DeliverySnapshot, bool, error) {
	return requestrepo.DeliverySnapshot{}, false, r.snapshotFailure
}

func TestUnclaimedDeliveryPropagatesLookupFailure(t *testing.T) {
	t.Parallel()
	for _, stage := range []string{"claim", "snapshot"} {
		t.Run(stage, func(t *testing.T) {
			b, j := newClaimProcessor(t, kindConnectionTest, []byte("{}"))
			failure := xerror.Wrapf("delivery lookup unavailable")
			repo := refusedDeliveryLookup{fakeRequestRepo: j.fakeRequestRepo}
			if stage == "claim" {
				repo.claimFailure = failure
			} else {
				repo.snapshotFailure = failure
			}
			b.repo = repo
			outcome, err := b.Process(t.Context(), j.request.ID)
			require.ErrorIs(t, err, failure)
			require.Zero(t, outcome)
			require.EqualValues(t, 1, j.claimCalls.Load())
			require.Zero(t, j.providerCalls)
			require.Zero(t, j.completeCalls.Load())
		})
	}
}

func TestClaimedCleanupMissingDelegationRecordsAuthorityLoss(t *testing.T) {
	t.Parallel()
	b, j := newClaimProcessor(t, kindDelegatedProjectGitLabCleanup, []byte("{}"))
	requireClaimRejection(t, b, j, delegatedProviderAuthorityLost)
}

func TestClaimedPipelineQueryRejectsMissingJob(t *testing.T) {
	t.Parallel()
	b, j := newClaimProcessor(t, kindDelegatedPipelineConnector, []byte(`{"queued_source":{},"data_source_type":"postgres","limits":{"MaxResponseBytes":64}}`))
	requireClaimRejection(t, b, j, delegatedProviderAuthorityLost)
	require.Zero(t, j.dispatchCalls)
}

func TestClaimedQueryRejectsInvalidFileBudget(t *testing.T) {
	t.Parallel()
	b, j := newClaimProcessor(t, kindQuery, []byte(`{"limits":{"MaxResponseBytes":64,"MaxFileBytes":-1}}`))
	requireClaimRejection(t, b, j, errorCodeQueryFailed)
	require.Zero(t, j.dispatchCalls)
}

func TestUnclaimedDeliveryRequiresRuntimePool(t *testing.T) {
	t.Parallel()
	b, j := newClaimProcessor(t, kindConnectionTest, []byte("{}"))
	b.runtimePool = nil
	outcome, err := b.Process(t.Context(), j.request.ID)
	require.ErrorContains(t, err, "connector runtime pool is required")
	require.Zero(t, outcome)
	require.Zero(t, j.claimCalls.Load())
	require.Zero(t, j.providerCalls)
}
