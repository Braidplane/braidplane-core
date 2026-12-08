package jobs

import (
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/rivertype"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
)

const (
	PipelineGitQueue                   = "pipeline_git"
	DelegatedPipelineGitQueue          = "pipeline_git_delegated"
	DelegatedPipelineGitRefreshQueue   = "pipeline_git_refresh_delegated_v2"
	DelegatedGitHubCreationQueue       = "pipeline_git_creation_delegated_v2"
	DelegatedGitBranchProposalQueue    = "pipeline_git_branch_delegated_v2"
	GitLabProposalQueue                = "pipeline_gitlab_proposal_v1"
	DelegatedProjectGitCleanupQueue    = "project_git_cleanup_delegated"
	DelegatedProjectGitLabCleanupQueue = "project_git_cleanup_gitlab_delegated"
)

var ErrPipelineProposalAuthorityDenied = xerror.New(
	xerror.KindUnauthorized,
	"PIPELINE_PROPOSAL_AUTHORITY_DENIED",
	"pipeline proposal provider authority is unavailable or revoked",
)

// PipelineGitWriteFileArgs is the durable River payload for writing a pipeline file.
type PipelineGitWriteFileArgs struct {
	InitiatingUserSlug slug.Slug `json:"initiating_user_slug,omitempty"`
	OrganizationSlug   slug.Slug `json:"organization_slug"`
	DataSourceSlug     slug.Slug `json:"data_source_slug"`
	PipelineSlug       slug.Slug `json:"pipeline_slug"`
	Branch             *string   `json:"branch,omitempty"`
	Path               string    `json:"path"`
	Content            []byte    `json:"content"`
	CommitMessage      string    `json:"commit_message"`
	FailIfExists       bool      `json:"fail_if_exists,omitempty"`
}

func (PipelineGitWriteFileArgs) Kind() string {
	return "pipeline_git_write_file"
}

func (PipelineGitWriteFileArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: PipelineGitQueue}
}

// PipelineGitDeleteFileArgs is the durable River payload for deleting a pipeline file.
type PipelineGitDeleteFileArgs struct {
	InitiatingUserSlug slug.Slug `json:"initiating_user_slug,omitempty"`
	OrganizationSlug   slug.Slug `json:"organization_slug"`
	DataSourceSlug     slug.Slug `json:"data_source_slug"`
	PipelineSlug       slug.Slug `json:"pipeline_slug"`
	Branch             *string   `json:"branch,omitempty"`
	Path               string    `json:"path"`
	CommitMessage      string    `json:"commit_message"`
}

func (PipelineGitDeleteFileArgs) Kind() string {
	return "pipeline_git_delete_file"
}

func (PipelineGitDeleteFileArgs) InsertOpts() river.InsertOpts {
	return river.InsertOpts{Queue: PipelineGitQueue}
}

// ProjectGitCleanupArgs adapts the retained inventory for the River queue.
type ProjectGitCleanupArgs model.ProjectGitCleanupArgs

func (ProjectGitCleanupArgs) Kind() string { return "project_git_cleanup" }

func (a ProjectGitCleanupArgs) InsertOpts() river.InsertOpts {
	if a.Provider.GitLabAccountID != "" {
		return river.InsertOpts{Queue: DelegatedProjectGitLabCleanupQueue}
	}
	return river.InsertOpts{Queue: DelegatedProjectGitCleanupQueue}
}

// PipelineGitPublishProposalArgs is the durable River payload for publishing a Git-authored draft proposal.
type PipelineGitPublishProposalArgs struct {
	Delegated        bool                                   `json:"delegated,omitempty"`
	CreationSlug     slug.Slug                              `json:"creation_slug,omitempty"`
	OrganizationSlug slug.Slug                              `json:"organization_slug"`
	ProjectSlug      slug.Slug                              `json:"project_slug"`
	DataSourceSlug   slug.Slug                              `json:"data_source_slug"`
	PipelineSlug     slug.Slug                              `json:"pipeline_slug"`
	MemberSlug       slug.Slug                              `json:"member_slug"`
	BaseRef          *string                                `json:"base_ref,omitempty"`
	BaseCommitSHA    *string                                `json:"base_commit_sha,omitempty"`
	ExpectedHeadSHA  *string                                `json:"expected_head_sha,omitempty"`
	BranchName       string                                 `json:"branch_name"`
	Path             string                                 `json:"path"`
	Content          []byte                                 `json:"content"`
	CommitMessage    string                                 `json:"commit_message"`
	ProposalTitle    string                                 `json:"proposal_title"`
	ProposalBody     string                                 `json:"proposal_body"`
	DraftSpecHash    string                                 `json:"draft_spec_hash"`
	PublishAttemptID string                                 `json:"publish_attempt_id" river:"unique"`
	Authority        model.PipelineProposalAuthorityPayload `json:"authority"`
	GitHubBinding    *model.GitHubProposalBinding           `json:"github_binding,omitempty"`

	PipelineUpdate       bool     `json:"pipeline_update,omitempty"`
	PipelineUpdateScopes []string `json:"pipeline_update_scopes,omitempty"`
}

func (a PipelineGitPublishProposalArgs) IsDelegatedGitHubDraft() bool {
	return a.IsDelegatedGitHubProposal() && a.CreationSlug == ""
}

func (a PipelineGitPublishProposalArgs) IsDelegatedGitHubProposal() bool {
	return a.Delegated && a.Authority.AuthoritySource == "github_app_installation"
}

func (a PipelineGitPublishProposalArgs) IsDelegatedGitBranchProposal() bool {
	return a.Delegated && a.Authority.PublicationMode == model.PipelineProposalModeRepositoryCredential &&
		a.Authority.AuthoritySource == "git_data_source_credential"
}

func (a PipelineGitPublishProposalArgs) IsGitLabOAuthProposal() bool {
	return a.Authority.AuthoritySource == model.PipelineProposalAuthoritySourceGitLabOAuth &&
		a.Authority.PublicationMode == model.PipelineProposalModeOrganizationService
}

// CheckDelegatedPublication prevents a delegated request from using the native-only executor.
func (a PipelineGitPublishProposalArgs) CheckDelegatedPublication() error {
	if a.PipelineUpdate && (!a.Delegated || a.CreationSlug != "" || len(a.PipelineUpdateScopes) != 2) {
		return ErrPipelineProposalAuthorityDenied
	}
	if a.Delegated && !a.IsDelegatedGitHubProposal() && !a.IsDelegatedGitBranchProposal() && !a.IsGitLabOAuthProposal() {
		return ErrPipelineProposalAuthorityDenied.Detail("repository has no delegated publication authority")
	}
	return nil
}

// PipelineGitRefreshProposalArgs refreshes one exact provider PR/MR into member-scoped draft state.
type PipelineGitRefreshProposalArgs struct {
	Delegated        bool      `json:"delegated,omitempty"`
	OrganizationSlug slug.Slug `json:"organization_slug"`
	ProjectSlug      slug.Slug `json:"project_slug"`
	DataSourceSlug   slug.Slug `json:"data_source_slug"`
	PipelineSlug     slug.Slug `json:"pipeline_slug"`
	MemberSlug       slug.Slug `json:"member_slug"`
	ProposalID       string    `json:"proposal_id"`
	RefreshAttemptID string    `json:"refresh_attempt_id"`
	model.GitProposalRefreshBinding
}

func (PipelineGitRefreshProposalArgs) Kind() string { return "pipeline_git_refresh_proposal" }

func (a PipelineGitRefreshProposalArgs) InsertOpts() river.InsertOpts {
	if a.Delegated {
		// Retries persist terminal state without reading the provider again.
		return river.InsertOpts{Queue: DelegatedPipelineGitRefreshQueue, MaxAttempts: 3}
	}
	return river.InsertOpts{Queue: PipelineGitQueue}
}

func (PipelineGitPublishProposalArgs) Kind() string {
	return "pipeline_git_publish_proposal"
}

func (a PipelineGitPublishProposalArgs) InsertOpts() river.InsertOpts {
	opts := river.InsertOpts{
		Queue:      PipelineGitQueue,
		UniqueOpts: river.UniqueOpts{ByArgs: true, ByState: rivertype.UniqueOptsByStateDefault()},
	}
	if a.IsGitLabOAuthProposal() {
		opts.Queue = GitLabProposalQueue
		opts.MaxAttempts = 1
	}
	return opts
}
