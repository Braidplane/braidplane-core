package executionbroker

import (
	"context"
	"encoding/json"

	"github.com/Braidplane/braidplane-core/pkg/uuid"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
)

func isDelegatedGitHubWrite(kind string) bool {
	return kind == kindDelegatedGitHubDraft || kind == kindDelegatedGitHubCreation
}

func isDelegatedGitWrite(kind string) bool {
	return kind == kindDelegatedGitDraft || kind == kindDelegatedGitCreation || kind == kindDelegatedGitLabDraft || kind == kindDelegatedGitLabCreation
}

func isDelegatedProposalWrite(kind string) bool {
	return isDelegatedGitHubWrite(kind) || isDelegatedGitWrite(kind)
}

func isGitLabProposalWrite(kind string) bool {
	return kind == kindGitLabDraft || kind == kindGitLabCreation || kind == kindDelegatedGitLabDraft || kind == kindDelegatedGitLabCreation
}

func isGuardedProposalWrite(kind string) bool {
	return isDelegatedProposalWrite(kind) || isGitLabProposalWrite(kind)
}

func (b *Broker) bindDelegatedProposalWrite(ctx context.Context, tx postgres.DBTX, id uuid.UUID, op pipelinegit.ProposalOperation) error {
	// Match the outbound request to its River arguments before handing it to the executor.
	request := map[string]any{
		"organization_slug": op.OrganizationSlug, "project_slug": op.ProjectSlug,
		"data_source_slug": op.DataSourceSlug, "pipeline_slug": op.PipelineSlug,
		"base_ref": op.BaseRef, "base_commit_sha": op.BaseCommitSHA, "expected_head_sha": op.ExpectedHeadSHA,
		"branch_name": op.BranchName, "path": op.Path, "content": op.Content, "commit_message": op.CommitMessage,
		"proposal_title": op.ProposalTitle, "proposal_body": op.ProposalBody,
		"publish_attempt_id": op.PublishAttemptID, "authority": op.Authority,
	}
	operation := "publishPipelineDraft"
	if op.CreateOnly {
		request["creation_slug"] = op.CreationSlug
		operation = "createPipelineProposal"
	} else if op.PipelineUpdate {
		operation = authorization.OperationUpdatePipeline
		request["pipeline_update"] = true
		request["pipeline_update_scopes"] = authorization.PipelineUpdateStageScopes(authorization.SourceDelegatedUser, operation)
	}
	args, err := json.Marshal(request)
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	scope := authorization.DelegationScopeKey(authorization.SourceDelegatedUser, operation)
	jobID := op.DelegatedGitHubJobID
	if op.DelegatedGitJobID > 0 {
		jobID = op.DelegatedGitJobID
	}
	bound, err := b.repo.BindDelegatedProposal(ctx, tx, id, jobID, scope, args)
	if err != nil {
		return err
	}
	if !bound {
		return pipelinegit.ErrProposalAuthorityInvalid
	}
	return nil
}
