package proofstatussvc

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/proofcandidates"
	"github.com/Braidplane/braidplane-core/postgres/proofreceipts"
	"github.com/Braidplane/braidplane-core/service/authorization"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
	"github.com/Braidplane/braidplane-core/service/worker/jobs"
)

type standingPublicationProducer interface {
	EnqueueStandingProofReceipt(context.Context, postgres.DBTX, jobs.ProofPublicationArgs) error
}

// PublishStanding queues a receipt under the consent retained by its webhook mapping.
func (s *service) PublishStanding(ctx context.Context, receipt model.ProofReceipt, mappingID int64) error {
	if !s.enabled || !s.standingEnabled {
		return nil
	}
	candidate := receipt.Candidate
	if mappingID <= 0 || mappingID != proofcandidates.AdmittedMappingID(ctx, candidate.OrganizationSlug) {
		return authorization.ErrQueuedDelegationDenied
	}
	producer, ok := s.publication.(standingPublicationProducer)
	if !ok {
		return xerror.Unavailable(xerror.DataSource).Detail("standing Proof publication is unavailable")
	}
	return s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		if _, err := authorization.CheckStandingProofPublication(ctx, tx, candidate.OrganizationSlug, mappingID); err != nil {
			if xerror.Is(err, authorization.ErrQueuedAuthorityLost) {
				return nil
			}
			return err
		}
		if err := authorization.LockStandingProofMapping(ctx, tx, candidate.OrganizationSlug, candidate.ProviderConnectionSlug, mappingID); err != nil {
			return err
		}
		if _, err := authorization.CheckStandingProofPublication(ctx, tx, candidate.OrganizationSlug, mappingID); err != nil {
			return err
		}
		provider, err := proofreceipts.FindStandingPublicationProvider(ctx, tx, candidate.OrganizationSlug, receipt.ID, mappingID)
		if err != nil {
			return err
		}
		provider.Binding.CredentialVersion = credentialssvc.RuntimeCredentialVersion(provider.CredentialSlug, provider.CredentialUpdatedAt)
		return producer.EnqueueStandingProofReceipt(ctx, tx, jobs.ProofPublicationArgs{
			Organization: candidate.OrganizationSlug, Project: candidate.ProjectSlug, Environment: candidate.EnvironmentSlug,
			Receipt: receipt.ID, Delegated: true, Provider: &provider.Binding, StandingMappingID: mappingID,
		})
	})
}
