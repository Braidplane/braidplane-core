package pipelinesvc

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/ptr"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	pipelinesrepo "github.com/Braidplane/braidplane-core/postgres/pipelines"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

type proposalUpdateRecorder interface {
	FindDraft(context.Context, slug.Slug, slug.Slug, slug.Slug, slug.Slug) (*pipelinesrepo.PipelineDraft, error)
	CompleteProposal(context.Context, pipelinegit.ProposalCompletion) error
	FailProposal(context.Context, pipelinegit.ProposalFailure) error
	CompleteProposalRefresh(context.Context, pipelinegit.ProposalRefreshCompletion) error
	FailProposalRefresh(context.Context, pipelinegit.ProposalRefreshFailure) error
}

type proposalUpdateAuthorizer interface {
	AuthorizeProposalPublish(context.Context, jobs.PipelineGitPublishProposalArgs) error
}

// ProposalLifecycle keeps creation state separate from imported-pipeline drafts.
type ProposalLifecycle struct {
	txm        postgres.TransactionManager
	updates    proposalUpdateRecorder
	authorizer proposalUpdateAuthorizer
	creations  *CreationService
}

func NewProposalLifecycle(txm postgres.TransactionManager, updates proposalUpdateRecorder, authorizer proposalUpdateAuthorizer, creations *CreationService) (*ProposalLifecycle, error) {
	if txm == nil || updates == nil || authorizer == nil || creations == nil {
		return nil, xerror.Unexpected().Detail("proposal lifecycle dependencies are required")
	}
	return &ProposalLifecycle{txm, updates, authorizer, creations}, nil
}

func draftPublishAuthorization(args jobs.PipelineGitPublishProposalArgs) authorization.Input {
	if args.CreationSlug != "" {
		return authorization.Input{
			Operation: "createPipelineProposal", Source: authorization.SourceDelegatedUser, UserSlug: args.MemberSlug,
			OrgSlug: &args.OrganizationSlug, Action: model.Create, Resource: model.ResourcePipelines,
			Target: model.AuthorizationTarget{Kind: "projects", Slug: args.ProjectSlug},
		}
	}
	operation := "publishPipelineDraft"
	if args.PipelineUpdate {
		operation = authorization.OperationUpdatePipeline
	}
	return authorization.Input{
		Operation: operation, Source: authorization.SourceDelegatedUser, UserSlug: args.MemberSlug,
		OrgSlug: &args.OrganizationSlug, Action: model.Update, Resource: model.ResourcePipelines,
		Target: model.AuthorizationTarget{Kind: "pipelines", ProjectSlug: args.ProjectSlug, Slug: args.PipelineSlug},
	}
}

func (s *ProposalLifecycle) RunQueuedProposal(ctx context.Context, jobID int64, args jobs.PipelineGitPublishProposalArgs, run func(context.Context) error) error {
	return authorization.RunQueuedOperation(ctx, s.txm, jobID, args.Delegated, draftPublishAuthorization(args), args, run)
}

func draftRefreshAuthorization(args jobs.PipelineGitRefreshProposalArgs) authorization.Input {
	return authorization.Input{
		Operation: "refreshPipelineDraftProposal", Source: authorization.SourceDelegatedUser, UserSlug: args.MemberSlug,
		OrgSlug: &args.OrganizationSlug, Action: model.Update, Resource: model.ResourcePipelines,
		Target: model.AuthorizationTarget{Kind: "pipelines", ProjectSlug: args.ProjectSlug, Slug: args.PipelineSlug},
	}
}

func (s *ProposalLifecycle) RunQueuedRefresh(ctx context.Context, jobID int64, args jobs.PipelineGitRefreshProposalArgs, credentialVersion string, run func(context.Context) error) error {
	return authorization.RunQueuedOperation(ctx, s.txm, jobID, args.Delegated, draftRefreshAuthorization(args), args, func(ctx context.Context) error {
		if args.Delegated {
			binding, err := postgres.InRead(ctx, s.txm, func(ctx context.Context, db postgres.DBTX) (pipelinesrepo.ProposalRefreshBinding, error) {
				return pipelinesrepo.FindProposalRefreshBinding(ctx, db, args.OrganizationSlug, args.ProjectSlug, args.DataSourceSlug)
			})
			if xerror.Is(err, pipelinesrepo.ErrPipelineReferenceNotFound) || (err == nil && binding.RepositoryBinding != args.RepositoryBinding) {
				return authorization.ErrQueuedAuthorityLost
			}
			if err != nil {
				return err
			}
			if credentialssvc.RuntimeCredentialVersion(binding.CredentialSlug, binding.CredentialUpdatedAt) != credentialVersion {
				return authorization.ErrQueuedAuthorityLost
			}
			draft, err := s.updates.FindDraft(ctx, args.OrganizationSlug, args.ProjectSlug, args.PipelineSlug, args.MemberSlug)
			if xerror.Is(err, ErrPipelineDraftNotFound) {
				return authorization.ErrQueuedAuthorityLost
			}
			if err != nil {
				return err
			}
			repositoryID := ptr.Value(draft.ProviderRepositoryID)
			if repositoryID == "" {
				repositoryID = binding.ProviderRepositoryID
			}
			if ptr.Value(draft.ProposalID) != args.ProposalID || ptr.Value(draft.RefreshAttemptID) != args.RefreshAttemptID ||
				ptr.Value(draft.ProposalProvider) != args.Provider || ptr.Value(draft.BranchName) != args.BranchName || repositoryID != args.ProviderRepositoryID {
				return authorization.ErrQueuedAuthorityLost
			}
		}
		return run(ctx)
	})
}

func (s *ProposalLifecycle) AuthorizeProposalPublish(ctx context.Context, args jobs.PipelineGitPublishProposalArgs) error {
	if args.CreationSlug != "" {
		return s.creations.AuthorizeProposalPublish(ctx, args)
	}
	return s.authorizer.AuthorizeProposalPublish(ctx, args)
}

func (s *ProposalLifecycle) CompleteProposal(ctx context.Context, completed pipelinegit.ProposalCompletion) error {
	if completed.CreationSlug != "" {
		return s.creations.CompleteProposal(ctx, completed)
	}
	return s.updates.CompleteProposal(ctx, completed)
}

func (s *ProposalLifecycle) FailProposal(ctx context.Context, failed pipelinegit.ProposalFailure) error {
	if failed.CreationSlug != "" {
		return s.creations.FailProposal(ctx, failed)
	}
	return s.updates.FailProposal(ctx, failed)
}

func (s *ProposalLifecycle) CompleteProposalRefresh(ctx context.Context, completed pipelinegit.ProposalRefreshCompletion) error {
	return s.updates.CompleteProposalRefresh(ctx, completed)
}

func (s *ProposalLifecycle) FailProposalRefresh(ctx context.Context, failed pipelinegit.ProposalRefreshFailure) error {
	return s.updates.FailProposalRefresh(ctx, failed)
}
