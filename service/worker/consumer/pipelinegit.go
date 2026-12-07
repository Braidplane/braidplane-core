package consumer

import (
	"context"
	"log/slog"

	"github.com/riverqueue/river"

	"github.com/Braidplane/braidplane-core/pkg/executiondelivery"
	"github.com/Braidplane/braidplane-core/pkg/gitprovider"
	"github.com/Braidplane/braidplane-core/pkg/logging"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/datasourcessvc"
	"github.com/Braidplane/braidplane-core/service/pipelinegit"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

// PipelineGitExecutor performs git side effects for pipeline jobs.
type PipelineGitExecutor interface {
	WriteFile(ctx context.Context, args jobs.PipelineGitWriteFileArgs) error
	DeleteFile(ctx context.Context, args jobs.PipelineGitDeleteFileArgs) error
	PublishProposal(ctx context.Context, args jobs.PipelineGitPublishProposalArgs) (*pipelinegit.ProposalResult, error)
	RefreshProposal(ctx context.Context, args jobs.PipelineGitRefreshProposalArgs) (*pipelinegit.ProposalResult, error)
}

// PipelineGitProposalRecorder persists safe proposal metadata after provider execution.
type PipelineGitProposalRecorder interface {
	CompleteProposal(ctx context.Context, completed pipelinegit.ProposalCompletion) error
	FailProposal(ctx context.Context, failed pipelinegit.ProposalFailure) error
	CompleteProposalRefresh(ctx context.Context, completed pipelinegit.ProposalRefreshCompletion) error
	FailProposalRefresh(ctx context.Context, failed pipelinegit.ProposalRefreshFailure) error
}

type PipelineGitProposalAuthorizer interface {
	AuthorizeProposalPublish(ctx context.Context, args jobs.PipelineGitPublishProposalArgs) error
	RunQueuedProposal(context.Context, int64, jobs.PipelineGitPublishProposalArgs, func(context.Context) error) error
	RunQueuedRefresh(context.Context, int64, jobs.PipelineGitRefreshProposalArgs, string, func(context.Context) error) error
}

type pipelineGitExecutorAdapter struct {
	fileExecutor     pipelinegit.FileExecutor
	proposalExecutor pipelinegit.ProposalExecutor
}

func NewPipelineGitExecutor(
	fileExecutor pipelinegit.FileExecutor,
	proposalExecutor pipelinegit.ProposalExecutor,
) (PipelineGitExecutor, error) {
	if fileExecutor == nil {
		return nil, xerror.Unexpected().Detail("pipeline git file executor is required")
	}
	if proposalExecutor == nil {
		return nil, xerror.Unexpected().Detail("pipeline git proposal executor is required")
	}

	return pipelineGitExecutorAdapter{fileExecutor: fileExecutor, proposalExecutor: proposalExecutor}, nil
}

func (a pipelineGitExecutorAdapter) WriteFile(
	ctx context.Context,
	args jobs.PipelineGitWriteFileArgs,
) error {
	ctx = executiondelivery.WithInitiatingUser(ctx, args.InitiatingUserSlug)
	return a.fileExecutor.WriteFile(ctx, pipelinegit.WriteFileOperation{
		OrganizationSlug: args.OrganizationSlug,
		DataSourceSlug:   args.DataSourceSlug,
		PipelineSlug:     args.PipelineSlug,
		Branch:           args.Branch,
		Path:             args.Path,
		Content:          args.Content,
		CommitMessage:    args.CommitMessage,
		FailIfExists:     args.FailIfExists,
	})
}

func (a pipelineGitExecutorAdapter) DeleteFile(
	ctx context.Context,
	args jobs.PipelineGitDeleteFileArgs,
) error {
	ctx = executiondelivery.WithInitiatingUser(ctx, args.InitiatingUserSlug)
	return a.fileExecutor.DeleteFile(ctx, pipelinegit.DeleteFileOperation{
		OrganizationSlug: args.OrganizationSlug,
		DataSourceSlug:   args.DataSourceSlug,
		PipelineSlug:     args.PipelineSlug,
		Branch:           args.Branch,
		Path:             args.Path,
		CommitMessage:    args.CommitMessage,
	})
}

func (a pipelineGitExecutorAdapter) PublishProposal(
	ctx context.Context,
	args jobs.PipelineGitPublishProposalArgs,
) (*pipelinegit.ProposalResult, error) {
	if err := args.CheckDelegatedPublication(); err != nil {
		return nil, err
	}
	ctx = executiondelivery.WithInitiatingUser(ctx, args.MemberSlug)
	if a.proposalExecutor == nil {
		return nil, xerror.ExecutionUnavailable().Detail("pipeline git proposal executor is required")
	}
	op := pipelinegit.ProposalOperation{
		ProjectSlug: args.ProjectSlug, PublishAttemptID: args.PublishAttemptID,
		CreationSlug:     args.CreationSlug,
		CreateOnly:       args.CreationSlug != "",
		PipelineUpdate:   args.PipelineUpdate,
		OrganizationSlug: args.OrganizationSlug,
		DataSourceSlug:   args.DataSourceSlug,
		PipelineSlug:     args.PipelineSlug,
		BaseRef:          args.BaseRef,
		BaseCommitSHA:    args.BaseCommitSHA,
		ExpectedHeadSHA:  args.ExpectedHeadSHA,
		BranchName:       args.BranchName,
		Path:             args.Path,
		Content:          args.Content,
		CommitMessage:    args.CommitMessage,
		ProposalTitle:    args.ProposalTitle,
		ProposalBody:     args.ProposalBody,
		Authority:        args.Authority,
	}
	switch {
	case args.IsDelegatedGitHubProposal():
		op.DelegatedGitHubJobID = authorization.QueuedJobID(ctx)
	case args.IsDelegatedGitBranchProposal() || (args.Delegated && args.IsGitLabOAuthProposal()):
		op.DelegatedGitJobID = authorization.QueuedJobID(ctx)
	}
	if args.Delegated && op.DelegatedGitHubJobID <= 0 && op.DelegatedGitJobID <= 0 {
		return nil, pipelinegit.ErrProposalAuthorityInvalid
	}
	return a.proposalExecutor.PublishProposal(ctx, op)
}

func (a pipelineGitExecutorAdapter) RefreshProposal(
	ctx context.Context,
	args jobs.PipelineGitRefreshProposalArgs,
) (*pipelinegit.ProposalResult, error) {
	ctx = executiondelivery.WithInitiatingUser(ctx, args.MemberSlug)
	op := pipelinegit.ProposalRefreshOperation{
		OrganizationSlug: args.OrganizationSlug,
		DataSourceSlug:   args.DataSourceSlug,
		ProposalID:       args.ProposalID,
	}
	if args.Delegated {
		op.DelegatedJobID = authorization.QueuedJobID(ctx)
		if op.DelegatedJobID <= 0 {
			return nil, pipelinegit.ErrProposalAuthorityInvalid
		}
		op.ProjectSlug, op.PipelineSlug, op.MemberSlug = args.ProjectSlug, args.PipelineSlug, args.MemberSlug
		op.RefreshAttemptID, op.GitProposalRefreshBinding = args.RefreshAttemptID, args.GitProposalRefreshBinding
	}
	return a.proposalExecutor.RefreshProposal(ctx, op)
}

func NewPipelineGitWriteFileWorker(
	pipelineGit PipelineGitExecutor,
	logger *slog.Logger,
) river.Worker[jobs.PipelineGitWriteFileArgs] {
	return &pipelineGitWriteFileWorker{
		pipelineGit: pipelineGit,
		logger:      logger,
	}
}

func NewPipelineGitDeleteFileWorker(
	pipelineGit PipelineGitExecutor,
	logger *slog.Logger,
) river.Worker[jobs.PipelineGitDeleteFileArgs] {
	return &pipelineGitDeleteFileWorker{
		pipelineGit: pipelineGit,
		logger:      logger,
	}
}

func NewPipelineGitPublishProposalWorker(
	pipelineGit PipelineGitExecutor,
	authorizer PipelineGitProposalAuthorizer,
	recorder PipelineGitProposalRecorder,
	logger *slog.Logger,
) river.Worker[jobs.PipelineGitPublishProposalArgs] {
	return &pipelineGitPublishProposalWorker{
		pipelineGit: pipelineGit,
		authorizer:  authorizer,
		recorder:    recorder,
		logger:      logger,
	}
}

func NewPipelineGitRefreshProposalWorker(
	pipelineGit PipelineGitExecutor,
	authorizer PipelineGitProposalAuthorizer,
	recorder PipelineGitProposalRecorder,
	logger *slog.Logger,
) river.Worker[jobs.PipelineGitRefreshProposalArgs] {
	return &pipelineGitRefreshProposalWorker{pipelineGit: pipelineGit, authorizer: authorizer, recorder: recorder, logger: logger}
}

type pipelineGitWriteFileWorker struct {
	river.WorkerDefaults[jobs.PipelineGitWriteFileArgs]

	pipelineGit PipelineGitExecutor
	logger      *slog.Logger
}

func (w *pipelineGitWriteFileWorker) Work(
	ctx context.Context,
	job *river.Job[jobs.PipelineGitWriteFileArgs],
) error {
	args := job.Args
	w.logger.InfoContext(
		ctx,
		"pipeline git write job started",
		slog.String("organization_slug", args.OrganizationSlug.String()),
		slog.String("data_source_slug", args.DataSourceSlug.String()),
		slog.String("pipeline_slug", args.PipelineSlug.String()),
	)

	err := w.pipelineGit.WriteFile(ctx, args)
	if err != nil {
		w.logger.ErrorContext(ctx, "pipeline git write job failed", logging.ErrorAttr(err))
		return pipelineGitJobError(err)
	}

	w.logger.InfoContext(ctx, "pipeline git write job succeeded")
	return nil
}

type pipelineGitDeleteFileWorker struct {
	river.WorkerDefaults[jobs.PipelineGitDeleteFileArgs]

	pipelineGit PipelineGitExecutor
	logger      *slog.Logger
}

type pipelineGitPublishProposalWorker struct {
	river.WorkerDefaults[jobs.PipelineGitPublishProposalArgs]

	pipelineGit PipelineGitExecutor
	authorizer  PipelineGitProposalAuthorizer
	recorder    PipelineGitProposalRecorder
	logger      *slog.Logger
}

type pipelineGitRefreshProposalWorker struct {
	river.WorkerDefaults[jobs.PipelineGitRefreshProposalArgs]
	pipelineGit PipelineGitExecutor
	authorizer  PipelineGitProposalAuthorizer
	recorder    PipelineGitProposalRecorder
	logger      *slog.Logger
}

func (w *pipelineGitDeleteFileWorker) Work(
	ctx context.Context,
	job *river.Job[jobs.PipelineGitDeleteFileArgs],
) error {
	args := job.Args
	w.logger.InfoContext(
		ctx,
		"pipeline git delete job started",
		slog.String("organization_slug", args.OrganizationSlug.String()),
		slog.String("data_source_slug", args.DataSourceSlug.String()),
		slog.String("pipeline_slug", args.PipelineSlug.String()),
	)

	err := w.pipelineGit.DeleteFile(ctx, args)
	if err != nil {
		w.logger.ErrorContext(ctx, "pipeline git delete job failed", logging.ErrorAttr(err))
		return pipelineGitJobError(err)
	}

	w.logger.InfoContext(ctx, "pipeline git delete job succeeded")
	return nil
}

func (w *pipelineGitPublishProposalWorker) Work(
	ctx context.Context,
	job *river.Job[jobs.PipelineGitPublishProposalArgs],
) error {
	args := job.Args
	if w.authorizer == nil {
		return xerror.Forbidden(xerror.Pipeline).Detail("pipeline proposal authority recheck is unavailable")
	}
	var jobID int64
	if job.JobRow != nil {
		jobID = job.ID
		if job.Queue == jobs.GitLabProposalQueue && !args.IsGitLabOAuthProposal() {
			return cancelQueuedOperation(authorization.ErrQueuedDelegationDenied)
		}
		if (job.Queue == jobs.DelegatedPipelineGitQueue || job.Queue == jobs.DelegatedGitHubCreationQueue || job.Queue == jobs.DelegatedGitBranchProposalQueue) && !args.Delegated {
			return cancelQueuedOperation(authorization.ErrQueuedDelegationDenied)
		}
	}
	if err := w.authorizer.RunQueuedProposal(ctx, jobID, args, func(ctx context.Context) error {
		if err := args.CheckDelegatedPublication(); err != nil {
			return err
		}
		return w.authorizer.AuthorizeProposalPublish(ctx, args)
	}); err != nil {
		if xerror.Is(err, authorization.ErrQueuedDelegationDenied) {
			return cancelQueuedOperation(err)
		}
		if xerror.Is(err, jobs.ErrPipelineProposalAuthorityDenied) || xerror.Is(err, authorization.ErrQueuedAuthorityLost) {
			return w.failPublishJob(ctx, args, err, river.JobCancel(err))
		}
		return err
	}
	if args.IsDelegatedGitHubProposal() && (args.GitHubBinding == nil ||
		(args.CreationSlug != "" && (job.JobRow == nil || job.Queue != jobs.DelegatedGitHubCreationQueue))) {
		err := pipelinegit.ErrProposalAuthorityInvalid.Detail("proposal must be queued with the current repository binding")
		return w.failPublishJob(ctx, args, err, river.JobCancel(err))
	}
	if args.IsDelegatedGitBranchProposal() && (job.JobRow == nil || job.Queue != jobs.DelegatedGitBranchProposalQueue) {
		err := pipelinegit.ErrProposalAuthorityInvalid.Detail("proposal must be queued with the current repository binding")
		return w.failPublishJob(ctx, args, err, river.JobCancel(err))
	}
	if args.IsGitLabOAuthProposal() && (job.JobRow == nil || job.Queue != jobs.GitLabProposalQueue) {
		return w.failPublishJob(ctx, args, pipelinegit.ErrProposalAuthorityInvalid, river.JobCancel(pipelinegit.ErrProposalAuthorityInvalid))
	}
	w.logger.InfoContext(
		ctx,
		"pipeline git proposal job started",
		slog.String("organization_slug", args.OrganizationSlug.String()),
		slog.String("project_slug", args.ProjectSlug.String()),
		slog.String("data_source_slug", args.DataSourceSlug.String()),
		slog.String("pipeline_slug", args.PipelineSlug.String()),
	)

	var credentialVersion func() string
	if args.IsDelegatedGitHubProposal() || args.IsDelegatedGitBranchProposal() || args.IsGitLabOAuthProposal() {
		ctx = authorization.WithQueuedJobID(ctx, jobID)
		check := func(ctx context.Context) error {
			err := w.authorizer.RunQueuedProposal(ctx, jobID, args, func(ctx context.Context) error {
				return w.authorizer.AuthorizeProposalPublish(ctx, args)
			})
			if xerror.Is(err, authorization.ErrQueuedDelegationDenied) || xerror.Is(err, authorization.ErrQueuedAuthorityLost) ||
				xerror.Is(err, jobs.ErrPipelineProposalAuthorityDenied) {
				return pipelinegit.ErrProposalAuthorityInvalid
			}
			return err
		}
		if args.IsDelegatedGitHubProposal() {
			ctx = datasourcessvc.WithGitHubProposalCredential(ctx, args.Authority, *args.GitHubBinding, check)
		} else {
			ctx, credentialVersion = datasourcessvc.WithGitBranchProposalCredential(ctx, args.Authority, func(ctx context.Context, version string) error {
				if args.IsGitLabOAuthProposal() {
					ctx = authorization.WithGitLabProposalVersion(ctx, version)
				}
				return check(ctx)
			})
		}
	}
	result, err := w.pipelineGit.PublishProposal(ctx, args)
	if err != nil {
		w.logger.ErrorContext(ctx, "pipeline git proposal job failed", logging.ErrorAttr(err))
		jobError := pipelineGitJobError(err)
		var cancelled *river.JobCancelError
		if args.Delegated && jobID > 0 && job.Attempt < job.MaxAttempts && !xerror.As(jobError, &cancelled) {
			// Keep the bound attempt queued until River finishes retrying it.
			return jobError
		}
		return w.failPublishJob(ctx, args, err, jobError)
	}
	if err := result.ValidatePublication(args.Authority, args.BranchName); err != nil {
		return w.failPublishJob(ctx, args, err, river.JobCancel(err))
	}

	if args.MemberSlug != "" {
		completed := pipelinegit.ProposalCompletion{
			CreationSlug:     args.CreationSlug,
			OrganizationSlug: args.OrganizationSlug,
			ProjectSlug:      args.ProjectSlug,
			PipelineSlug:     args.PipelineSlug,
			MemberSlug:       args.MemberSlug,
			Provider:         result.Provider,
			ProposalID:       result.ProposalID,
			ProposalURL:      result.ProposalURL,
			ProposalState:    result.ProposalState,
			BranchName:       result.BranchName,
			BranchHeadSHA:    result.BranchHeadSHA,
			DraftSpecHash:    args.DraftSpecHash,
			PublishAttemptID: args.PublishAttemptID,
			Authority:        args.Authority,
		}
		if err := w.authorizer.RunQueuedProposal(ctx, jobID, args, func(ctx context.Context) error {
			if args.IsGitLabOAuthProposal() {
				ctx = authorization.WithGitLabProposalVersion(ctx, credentialVersion())
			}
			if args.Delegated || args.IsGitLabOAuthProposal() {
				if err := w.authorizer.AuthorizeProposalPublish(ctx, args); err != nil {
					return err
				}
			}
			return w.recorder.CompleteProposal(ctx, completed)
		}); err != nil {
			if xerror.Is(err, authorization.ErrQueuedDelegationDenied) {
				return cancelQueuedOperation(err)
			}
			if (args.Delegated || args.IsGitLabOAuthProposal()) && (xerror.Is(err, authorization.ErrQueuedAuthorityLost) || xerror.Is(err, jobs.ErrPipelineProposalAuthorityDenied) || xerror.Is(err, pipelinegit.ErrProposalAuthorityInvalid)) {
				return w.failPublishJob(ctx, args, err, river.JobCancel(err))
			}
			w.logger.ErrorContext(ctx, "pipeline git proposal metadata persistence failed", logging.ErrorAttr(err))
			return err
		}
	}

	w.logger.InfoContext(ctx, "pipeline git proposal job succeeded")
	return nil
}

func (w *pipelineGitPublishProposalWorker) failPublishJob(
	ctx context.Context,
	args jobs.PipelineGitPublishProposalArgs,
	failure, jobError error,
) error {
	if args.MemberSlug == "" {
		return jobError
	}
	failed := proposalFailure(
		args.OrganizationSlug, args.ProjectSlug, args.PipelineSlug, args.MemberSlug,
		args.PublishAttemptID, failure,
	)
	failed.CreationSlug = args.CreationSlug
	if args.IsDelegatedGitBranchProposal() && xerror.Is(failure, gitprovider.ErrProposalWriteUncertain) {
		failed.FailureMessage = "Git proposal push could not be confirmed. Inspect proposal branch " + args.BranchName + " before retrying."
	}
	if args.IsGitLabOAuthProposal() && xerror.Is(failure, gitprovider.ErrProposalWriteUncertain) {
		failed.FailureMessage = "GitLab publication could not be confirmed. Inspect proposal branch " + args.BranchName + " and its merge request before retrying."
	}
	if args.IsGitLabOAuthProposal() && xerror.Is(failure, pipelinegit.ErrProposalReviewIncomplete) {
		failed.FailureCode = pipelinegit.ProposalReviewIncompleteCode
		failed.FailureMessage = "The proposal branch exists in GitLab. Inspect branch " + args.BranchName + " and its merge request before retrying."
	}
	if xerror.Is(failure, pipelinegit.ErrProposalAuthorityInvalid) || xerror.Is(failure, jobs.ErrPipelineProposalAuthorityDenied) ||
		xerror.Is(failure, authorization.ErrQueuedAuthorityLost) {
		failed.FailureCode = pipelinegit.ProposalAuthorityRevokedCode
		failed.FailureMessage = "Publishing authority was revoked. Check proposal branch " + args.BranchName + " in the repository. If it was pushed, it remains available for manual recovery."
	}
	if err := w.recorder.FailProposal(ctx, failed); err != nil {
		if xerror.Is(failure, gitprovider.ErrProposalWriteUncertain) {
			w.logger.ErrorContext(ctx, "could not record uncertain Git proposal write", logging.ErrorAttr(err))
			return jobError
		}
		// A deleted draft or superseded creation attempt no longer needs a terminal write.
		if xerror.Is(err, xerror.NotFound(xerror.PipelineDraft)) || (args.CreationSlug != "" && (xerror.Is(err, xerror.NotFound(xerror.Pipeline)) || xerror.Is(err, jobs.ErrPipelineProposalAuthorityDenied))) {
			return jobError
		}
		return xerror.Wrapf("persist pipeline proposal failure: %w", err)
	}
	return jobError
}

var (
	errPersistProposalRefreshFailure = xerror.New(xerror.KindUnavailable, "PROPOSAL_REFRESH_FAILURE_PERSISTENCE", "persist delegated proposal refresh failure")
	errPersistProposalRefreshRefusal = xerror.New(xerror.KindUnavailable, "PROPOSAL_REFRESH_REFUSAL_PERSISTENCE", "persist refused delegated proposal refresh")
)

func (w *pipelineGitRefreshProposalWorker) Work(
	ctx context.Context,
	job *river.Job[jobs.PipelineGitRefreshProposalArgs],
) error {
	args := job.Args
	if w.authorizer == nil {
		return xerror.Forbidden(xerror.Pipeline).Detail("pipeline proposal refresh authorization is unavailable")
	}
	var jobID int64
	if job.JobRow != nil {
		jobID = job.ID
		if (job.Queue == jobs.DelegatedPipelineGitQueue || job.Queue == jobs.DelegatedPipelineGitRefreshQueue) && !args.Delegated {
			return cancelQueuedOperation(authorization.ErrQueuedDelegationDenied)
		}
	}
	currentVersion := func() string { return "" }
	if args.Delegated {
		if job.JobRow == nil || job.Queue != jobs.DelegatedPipelineGitRefreshQueue || args.CredentialVersion == "" {
			return w.handleRefreshAuthorizationError(ctx, args, authorization.ErrQueuedAuthorityLost)
		}
		if job.Attempt != 1 {
			// River records the safe error returned by the previous attempt. Retried jobs only write metadata.
			if len(job.Errors) > 0 && job.Errors[len(job.Errors)-1].Error == errPersistProposalRefreshRefusal.Error() {
				return w.finishRefreshFailure(ctx, args, authorization.ErrQueuedAuthorityLost)
			}
			return w.finishRefreshFailure(ctx, args, xerror.ExecutionUnavailable())
		}
		ctx = authorization.WithQueuedJobID(ctx, jobID)
		ctx, currentVersion = datasourcessvc.WithGitProposalRefreshCredential(ctx, args.GitProposalRefreshBinding, func(ctx context.Context, version string) error {
			return w.authorizer.RunQueuedRefresh(ctx, jobID, args, version, func(context.Context) error { return nil })
		})
	}
	if err := w.authorizer.RunQueuedRefresh(ctx, jobID, args, currentVersion(), func(context.Context) error { return nil }); err != nil {
		return w.handleRefreshAuthorizationError(ctx, args, err)
	}
	result, err := w.pipelineGit.RefreshProposal(ctx, args)
	if err != nil {
		if xerror.Is(err, authorization.ErrQueuedAuthorityLost) || xerror.Is(err, authorization.ErrQueuedDelegationDenied) {
			return w.handleRefreshAuthorizationError(ctx, args, err)
		}
		w.logger.ErrorContext(ctx, "pipeline git proposal refresh failed", logging.ErrorAttr(err))
		return w.finishRefreshFailure(ctx, args, err)
	}
	if result == nil {
		err := xerror.Unexpected().Detail("pipeline git proposal refresh returned nil result")
		return w.finishRefreshFailure(ctx, args, err)
	}
	if result.ProposalID != args.ProposalID {
		err := xerror.Unexpected().Detail("provider proposal refresh returned a different proposal ID")
		return w.finishRefreshFailure(ctx, args, err)
	}
	completed := pipelinegit.ProposalRefreshCompletion{
		OrganizationSlug: args.OrganizationSlug,
		ProjectSlug:      args.ProjectSlug,
		PipelineSlug:     args.PipelineSlug,
		MemberSlug:       args.MemberSlug,
		Provider:         result.Provider,
		ProposalID:       result.ProposalID,
		ProposalURL:      result.ProposalURL,
		ProposalState:    result.ProposalState,
		BranchName:       result.BranchName,
		BranchHeadSHA:    result.BranchHeadSHA,
		RefreshAttemptID: args.RefreshAttemptID,
		Delegated:        args.Delegated,
	}
	if err := w.authorizer.RunQueuedRefresh(ctx, jobID, args, currentVersion(), func(ctx context.Context) error {
		return w.recorder.CompleteProposalRefresh(ctx, completed)
	}); err != nil {
		return w.handleRefreshAuthorizationError(ctx, args, err)
	}
	w.logger.InfoContext(ctx, "pipeline git proposal refresh succeeded",
		slog.String("organization_slug", args.OrganizationSlug.String()),
		slog.String("pipeline_slug", args.PipelineSlug.String()),
		slog.String("proposal_id", args.ProposalID))
	return nil
}

func (w *pipelineGitRefreshProposalWorker) handleRefreshAuthorizationError(ctx context.Context, args jobs.PipelineGitRefreshProposalArgs, err error) error {
	if xerror.Is(err, authorization.ErrQueuedAuthorityLost) {
		return w.finishRefreshFailure(ctx, args, err)
	}
	if xerror.Is(err, authorization.ErrQueuedDelegationDenied) {
		return cancelQueuedOperation(err)
	}
	return err
}

func cancelQueuedOperation(err error) error {
	return xerror.Wrapf("cancel unauthorized queued operation: %w", river.JobCancel(err))
}

func (w *pipelineGitRefreshProposalWorker) finishRefreshFailure(ctx context.Context, args jobs.PipelineGitRefreshProposalArgs, failure error) error {
	persistErr := w.recordRefreshFailure(ctx, args, failure)
	if !args.Delegated {
		return pipelineGitJobError(failure)
	}
	if xerror.Is(failure, authorization.ErrQueuedAuthorityLost) {
		if persistErr != nil {
			return errPersistProposalRefreshRefusal
		}
		return cancelQueuedOperation(failure)
	}
	if persistErr != nil {
		return errPersistProposalRefreshFailure
	}
	return xerror.Wrapf("cancel failed delegated proposal refresh: %w", river.JobCancel(xerror.ExecutionUnavailable()))
}

func (w *pipelineGitRefreshProposalWorker) recordRefreshFailure(
	ctx context.Context,
	args jobs.PipelineGitRefreshProposalArgs,
	failure error,
) error {
	failed := proposalFailure(args.OrganizationSlug, args.ProjectSlug, args.PipelineSlug, args.MemberSlug, "", failure)
	if xerror.Is(failure, authorization.ErrQueuedAuthorityLost) {
		failed.FailureCode = pipelinegit.ProposalAuthorityRevokedCode
		failed.FailureMessage = "Proposal refresh authority changed. Request a new refresh to read the provider again."
	}
	if err := w.recorder.FailProposalRefresh(ctx, pipelinegit.ProposalRefreshFailure{
		OrganizationSlug: args.OrganizationSlug, ProjectSlug: args.ProjectSlug,
		PipelineSlug: args.PipelineSlug, MemberSlug: args.MemberSlug,
		ProposalID: args.ProposalID, RefreshAttemptID: args.RefreshAttemptID,
		Delegated:   args.Delegated,
		FailureCode: failed.FailureCode, FailureMessage: failed.FailureMessage,
	}); err != nil {
		w.logger.ErrorContext(ctx, "pipeline git proposal refresh failure state persistence failed", logging.ErrorAttr(err))
		return err
	}
	return nil
}

func pipelineGitJobError(err error) error {
	if xerror.Is(err, gitprovider.ErrProposalWriteUncertain) || xerror.Is(err, pipelinegit.ErrProposalReviewIncomplete) {
		return xerror.Wrapf("cancel unconfirmed pipeline proposal: %w", river.JobCancel(err))
	}
	if xerror.Is(err, pipelinegit.ErrProposalAuthorityInvalid) {
		return xerror.Wrapf("cancel revoked pipeline proposal: %w", river.JobCancel(err))
	}
	if xerror.Is(err, pipelinegit.ErrCreationTargetExists) {
		return xerror.Wrapf("cancel conflicting pipeline creation: %w", river.JobCancel(err))
	}
	if xerror.Is(err, executiondelivery.ErrAccountUnavailable) {
		return xerror.Wrapf("cancel account-bound pipeline Git job: %w", river.JobCancel(err))
	}
	return err
}

func proposalFailure(
	organizationSlug, projectSlug, pipelineSlug, memberSlug slug.Slug,
	publishAttemptID string,
	failure error,
) pipelinegit.ProposalFailure {
	failureCode := "provider_unavailable"
	failureMessage := "Git proposal provider operation failed; retry is available."
	if xerror.Is(failure, pipelinegit.ErrCreationTargetExists) {
		failureCode = "target_file_exists"
		failureMessage = "The pipeline file already exists; sync the repository or choose another pipeline name."
	}
	if xerror.Is(failure, executiondelivery.ErrAccountUnavailable) {
		failureCode = "account_unavailable"
		failureMessage = "The initiating account is unavailable; this job has been cancelled."
	}
	if xerror.Is(failure, authorization.ErrQueuedAuthorityLost) {
		failureCode = pipelinegit.ProposalAuthorityRevokedCode
		failureMessage = "Proposal authority expired, changed, or was revoked. Start a new request to try again."
	}
	if xerror.Is(failure, gitprovider.ErrProposalWriteUncertain) {
		failureCode = pipelinegit.ProposalWriteUncertainCode
		failureMessage = "Git proposal write could not be confirmed. Inspect the proposal branch and pull request in GitHub before retrying."
	}
	var conflict *pipelinegit.ProposalBranchHeadConflictError
	if xerror.As(failure, &conflict) {
		failureCode = "branch_conflict"
		failureMessage = "The proposal branch changed after it was last observed; refresh before retrying."
	}
	return pipelinegit.ProposalFailure{
		OrganizationSlug: organizationSlug,
		ProjectSlug:      projectSlug,
		PipelineSlug:     pipelineSlug,
		MemberSlug:       memberSlug,
		PublishAttemptID: publishAttemptID,
		FailureCode:      failureCode,
		FailureMessage:   failureMessage,
	}
}
