package proofreceiptsvc

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/queue"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/proofreceipts"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

type delegatedReceiptPublicationProducer interface {
	EnqueueDelegatedProofReceipt(context.Context, postgres.DBTX, jobs.ProofPublicationArgs) (queue.QueuedJob, error)
}

func (s *liveSelection) enqueueDelegatedPublication(ctx context.Context, tx postgres.DBTX, candidate slug.Slug, receipt *proofreceipts.Receipt) error {
	producer, ok := s.compiler.publication.(delegatedReceiptPublicationProducer)
	if !ok {
		return xerror.ExecutionUnavailable().Detail("delegated Proof publication queue is unavailable")
	}
	args := jobs.ProofPublicationArgs{
		Delegated: true, Actor: s.actor, Candidate: candidate, Observations: s.jobs, Receipt: receipt.Value.ID,
		Organization: s.scope.Organization, Project: s.scope.Project, Environment: s.scope.Environment,
	}
	job, err := producer.EnqueueDelegatedProofReceipt(ctx, tx, args)
	if err != nil {
		return err
	}
	input, additional := ProofPublicationInputs(args)
	if err := authorization.SaveQueuedDelegation(ctx, tx, job.ID, input, ProofPublicationRequest{args, receipt.Value}, additional...); err != nil {
		return err
	}
	if job.ID == receipt.PublicationJobID {
		return nil
	}
	return proofreceipts.BindDelegatedPublication(ctx, tx, args.Organization, args.Receipt, receipt.PublicationJobID, job.ID)
}

type ProofPublicationRequest struct {
	Args    jobs.ProofPublicationArgs
	Receipt model.ProofReceipt
}

func ProofPublicationInputs(args jobs.ProofPublicationArgs) (authorization.Input, []authorization.Input) {
	environment := model.AuthorizationTarget{Kind: "project_environments", ProjectSlug: args.Project, EnvironmentSlug: args.Environment}
	input := authorization.Input{
		Source: authorization.SourceDelegatedUser, Operation: "compileObservedProofReceipt", OrgSlug: &args.Organization,
		UserSlug: args.Actor, Action: model.Execute, Resource: model.ResourcePipelines, Target: environment,
	}
	return input, []authorization.Input{
		{Action: model.Read, Resource: model.ResourcePipelines, Target: environment},
		{Action: model.Read, Resource: model.ResourceDataSources},
	}
}
