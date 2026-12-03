package executionbroker

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	requestrepo "github.com/Braidplane/braidplane-core/postgres/executionrequests"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
)

const kindDelegatedProposalRefresh = "git_delegated_proposal_refresh"

func (b *Broker) bindDelegatedProposalRefresh(ctx context.Context, tx postgres.DBTX, id uuid.UUID, request pipelinegit.RemoteProposalRefreshRequest) error {
	op, auth := request.Operation, request.Auth
	credentialSlug, rev, ok := strings.Cut(auth.CredentialReference, "/")
	at, err := time.Parse(time.RFC3339Nano, rev)
	if !ok || credentialSlug == "" || err != nil {
		return authorization.ErrQueuedAuthorityLost
	}
	args, err := json.Marshal(struct {
		Delegated        bool      `json:"delegated"`
		OrganizationSlug slug.Slug `json:"organization_slug"`
		ProjectSlug      slug.Slug `json:"project_slug"`
		DataSourceSlug   slug.Slug `json:"data_source_slug"`
		PipelineSlug     slug.Slug `json:"pipeline_slug"`
		MemberSlug       slug.Slug `json:"member_slug"`
		ProposalID       string    `json:"proposal_id"`
		RefreshAttemptID string    `json:"refresh_attempt_id"`
		model.GitProposalRefreshBinding
	}{
		Delegated: true, OrganizationSlug: op.OrganizationSlug, ProjectSlug: op.ProjectSlug, DataSourceSlug: op.DataSourceSlug,
		PipelineSlug: op.PipelineSlug, MemberSlug: op.MemberSlug, ProposalID: op.ProposalID, RefreshAttemptID: op.RefreshAttemptID,
		GitProposalRefreshBinding: op.GitProposalRefreshBinding,
	})
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	bound, err := b.repo.BindDelegatedProposalRefresh(ctx, tx, requestrepo.ProposalRefreshTarget{
		RequestID: id, JobID: op.DelegatedJobID, QueuedArgs: args, ConfigDigest: auth.GitConfigurationHash,
		Provider: auth.DataSourceType.String(), CredentialSlug: credentialSlug, CredentialUpdatedAt: at,
	})
	if err != nil {
		return err
	}
	if !bound {
		return authorization.ErrQueuedAuthorityLost
	}
	return nil
}

func (b *Broker) checkDelegatedProposalRefresh(ctx context.Context, id, claim uuid.UUID) error {
	scope := authorization.DelegationScopeKey(authorization.SourceDelegatedUser, "refreshPipelineDraftProposal")
	facts, err := postgres.InRead(postgres.WithoutTransaction(ctx), b.txm, func(ctx context.Context, db postgres.DBTX) (model.AuthorizationFacts, error) {
		return b.repo.ClaimedProposalRefreshAuthorization(ctx, db, id, claim, scope)
	})
	if err != nil {
		return err
	}
	allowed, err := authorization.CanWithResolvedFacts(ctx, model.Update, model.ResourcePipelines, facts)
	if err != nil {
		return err
	}
	if !allowed {
		return authorization.ErrQueuedAuthorityLost
	}
	return nil
}
