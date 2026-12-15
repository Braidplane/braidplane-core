package datasourcessvc

import (
	"context"
	"time"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/postgres"
	repods "github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
)

// Probe the replacement without resolving, refreshing or marking the saved grant.
func (s *service) validateBigQueryWrites(ctx context.Context, install credentialssvc.CredentialInstall, candidate credentialssvc.RuntimeCredential) error {
	org, source := install.Owner.OrgSlug, install.Owner.DataSourceSlug
	stored, err := s.findRepoDataSource(ctx, org, source)
	if err != nil {
		return err
	}
	ds, err := toDataSourceFromRepo(stored)
	if err != nil {
		return err
	}
	if !ds.CanRequestBigQueryWrites() || install.ExpectedSourceRevision == nil ||
		ds.ConnectionRevision != *install.ExpectedSourceRevision || ds.Credential.Slug != install.ExpectedCredentialSlug {
		return ErrConnectionTestConflict
	}
	return s.runConnectionTest(ctx, org, source, ds.Type, ds.Config, candidate.PlaintextJSON)
}

// The credential service has rechecked and locked the source and attached
// the tested grant. Joining its transaction keeps every change reversible.
func (s *service) finalizeBigQueryWrites(ctx context.Context, install credentialssvc.CredentialInstall) error {
	org, source := install.Owner.OrgSlug, install.Owner.DataSourceSlug
	return s.txm.RunInTx(ctx, func(ctx context.Context, tx postgres.DBTX) error {
		ds, err := s.repo.FindBySlug(ctx, tx, org, source)
		if err != nil {
			return err
		}
		if ds.Type != model.DataSourceTypeBigQuery || !ds.ReadOnly || !ds.IsActive {
			return ErrConnectionTestConflict
		}
		if err := s.repo.SetReadOnly(ctx, tx, org, source, false); err != nil {
			return err
		}
		saved, err := s.recordConnectionSuccess(ctx, tx, org, source, &repods.MarkTestSuccessParams{ExpectedRevision: ds.ConnectionTestRevision, TestedAt: time.Now().UTC()})
		if err != nil {
			return err
		}
		return s.recordDataSourceEvent(ctx, tx, org, install.Actor, saved, model.EventActionUpdate)
	})
}
