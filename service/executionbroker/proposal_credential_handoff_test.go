package executionbroker

import (
	"context"
	"io"
	"testing"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/postgres"
	requestrepo "github.com/Braidplane/braidplane-core/postgres/executionrequests"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/eventrecorder"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
	"github.com/stretchr/testify/require"
)

type proposalOwnershipStore struct {
	fakeRequestRepo
	target  requestrepo.ProposalRefreshTarget
	failure error
}

func (s *proposalOwnershipStore) BindDelegatedProposalRefresh(_ context.Context, _ postgres.DBTX, target requestrepo.ProposalRefreshTarget) (bool, error) {
	s.target = target
	return false, s.failure
}

func (s *proposalOwnershipStore) ClaimedProposalRefreshAuthorization(context.Context, postgres.DBTX, uuid.UUID, uuid.UUID, string) (model.AuthorizationFacts, error) {
	return model.AuthorizationFacts{}, s.failure
}

func (s *proposalOwnershipStore) BindDelegatedProposal(context.Context, postgres.DBTX, uuid.UUID, int64, string, []byte) (bool, error) {
	return false, s.failure
}

func TestProposalRefreshRejectsMissingOwnershipAndPreservesStorageErrors(t *testing.T) {
	ctx, id := t.Context(), uuid.New()
	store := &proposalOwnershipStore{}
	b := &Broker{repo: store, txm: fakeTXM{}}
	request := pipelinegit.RemoteProposalRefreshRequest{}
	request.Operation.DelegatedJobID = 42
	require.ErrorIs(t, b.bindDelegatedProposalRefresh(ctx, nil, id, request), authorization.ErrQueuedAuthorityLost)
	require.Zero(t, store.target)
	request.Auth = repositoryWriteAuth(model.DataSourceTypeGit)
	require.ErrorIs(t, b.bindDelegatedProposalRefresh(ctx, nil, id, request), authorization.ErrQueuedAuthorityLost)
	require.Equal(t, id, store.target.RequestID)
	require.Equal(t, int64(42), store.target.JobID)
	require.Equal(t, "deploy", store.target.CredentialSlug)
	require.Equal(t, request.Auth.GitConfigurationHash, store.target.ConfigDigest)
	require.ErrorIs(t, b.bindDelegatedProposalWrite(ctx, nil, id, pipelinegit.ProposalOperation{DelegatedGitJobID: 42}), pipelinegit.ErrProposalAuthorityInvalid)
	store.failure = io.ErrUnexpectedEOF
	require.ErrorIs(t, b.bindDelegatedProposalRefresh(ctx, nil, id, request), store.failure)
	require.ErrorIs(t, b.checkDelegatedProposalRefresh(ctx, id, uuid.New()), store.failure)
	require.ErrorIs(t, b.bindDelegatedProposalWrite(ctx, nil, id, pipelinegit.ProposalOperation{DelegatedGitJobID: 42}), store.failure)
}

type unavailableHandoffRecorder struct{}

func (unavailableHandoffRecorder) Record(context.Context, slug.Slug, model.EventActor, eventrecorder.Event) (*model.Event, error) {
	return nil, io.ErrUnexpectedEOF
}

func TestRepositoryDeleteRequiresCredentialAudit(t *testing.T) {
	b := &Broker{}
	request := pipelinegit.RemoteDeleteRequest{Auth: repositoryWriteAuth(model.DataSourceTypeGit)}
	record := func() error { return b.recordCredentialHandoff(t.Context(), "tenant", uuid.New(), "delete", request) }
	require.ErrorIs(t, record(), credentialssvc.ErrCredentialAuditUnavailable)
	b.audit = unavailableHandoffRecorder{}
	require.ErrorIs(t, record(), credentialssvc.ErrCredentialAuditUnavailable)
	b.audit = testCredentialHandoffRecorder{}
	require.NoError(t, record())
}
