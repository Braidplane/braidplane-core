package executionbroker

import (
	"context"
	"encoding/json"

	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
)

func uncertainExecution(kind string) *xerror.Error {
	if kind == kindDelegatedGitHubDraft {
		return gitprovider.ErrProposalWriteUncertain
	}
	return ErrAmbiguousExecution
}

func (b *Broker) bindDelegatedGitHubDraft(ctx context.Context, tx postgres.DBTX, id uuid.UUID, op pipelinegit.ProposalOperation) error {
	// Match the outbound request to its River arguments before handing it to the executor.
	args, err := json.Marshal(map[string]any{
		"organization_slug": op.OrganizationSlug, "project_slug": op.ProjectSlug,
		"data_source_slug": op.DataSourceSlug, "pipeline_slug": op.PipelineSlug,
		"base_ref": op.BaseRef, "base_commit_sha": op.BaseCommitSHA, "expected_head_sha": op.ExpectedHeadSHA,
		"branch_name": op.BranchName, "path": op.Path, "content": op.Content, "commit_message": op.CommitMessage,
		"proposal_title": op.ProposalTitle, "proposal_body": op.ProposalBody,
		"publish_attempt_id": op.PublishAttemptID, "authority": op.Authority,
	})
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	scope := authorization.DelegationScopeKey(authorization.SourceDelegatedUser, "publishPipelineDraft")
	bound, err := b.repo.BindDelegatedGitHubDraft(ctx, tx, id, op.DelegatedGitHubJobID, scope, args)
	if err != nil {
		return err
	}
	if !bound {
		return pipelinegit.ErrProposalAuthorityInvalid
	}
	return nil
}
