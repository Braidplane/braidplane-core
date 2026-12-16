package capture

import (
	"context"
	"crypto/sha256"
	"encoding/hex"

	"github.com/Braidplane/braidplane-core/connector"
	adapter "github.com/Braidplane/braidplane-core/connector/sql/postgres"
	"github.com/Braidplane/braidplane-core/connector/types"
	"github.com/Braidplane/braidplane-core/pkg/connector/providercall"
	"github.com/Braidplane/braidplane-core/pkg/connector/result"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/postgres/postgrescapture"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
)

// Assignment binds an operator-approved source to a run. The logical pipeline
// reference can have a different slug from the physical data source.
type Assignment struct {
	Owner    postgrescapture.Owner
	Run      postgrescapture.Run
	Source   adapter.CaptureSource
	Identity connector.RuntimeIdentity
	Limits   types.ExecutionLimits
}

// Poll requires an existing generation. Missing progress never starts setup.
type Poll struct {
	Assignment
	Generation [16]byte
}

func (p Assignment) matches() bool {
	id, owner, source := p.Identity, p.Owner, p.Source
	return id.OrganizationSlug != "" && id.OrganizationSlug == p.Run.Org && id.DataSourceType == model.DataSourceTypePostgres && id.DataSourceSlug != "" && id.CredentialVersion != "" &&
		source.SystemID != 0 && source.SystemID == owner.SystemID && source.Slot != "" && source.Slot == owner.SlotName && source.Digest != [32]byte{} && source.Digest == owner.Digest
}

// ReadPostgres requires the dispatcher's credential and authorization check.
// Load the endpoint from the enrolled source, never from a job payload.
func (s *Store) ReadPostgres(ctx context.Context, manager *connector.Manager, p Poll, credentials []byte) (result.SQLResult, *Delivery, error) {
	id, owner, source := p.Identity, p.Owner, p.Source
	if manager == nil || !p.matches() {
		return result.SQLResult{}, nil, postgrescapture.ErrOwnership
	}
	return s.Read(ctx, owner, p.Generation, p.Run, func(ctx context.Context, progress func(context.Context) (uint64, error)) (result.SQLResult, Batch, error) {
		config, err := s.sourceConfig(ctx, p.Assignment, false)
		if err != nil {
			return result.SQLResult{}, Batch{}, err
		}
		// A claim can outlive a configuration or credential change. Check
		// the physical source before sending START_REPLICATION or feedback.
		guarded := providercall.WithAdditionalCheck(ctx, func(child context.Context) error {
			_, err := s.sourceConfig(child, p.Assignment, false)
			return err
		})
		observed, err := manager.ReadPostgresCapture(guarded, id, config, credentials, source, p.Limits, progress)
		if err == nil {
			err = providercall.Check(guarded)
		}
		if err != nil {
			return result.SQLResult{}, Batch{}, err
		}
		return observed.Result, Batch{End: observed.End, Data: observed.Data}, nil
	})
}

func (s *Store) sourceConfig(ctx context.Context, p Assignment, setup bool) ([]byte, error) {
	var config []byte
	err := s.txm.RunRead(ctx, func(ctx context.Context, db postgres.DBTX) error {
		// Before enrollment there is no claim to check with VerifyScope.
		if setup {
			if err := postgrescapture.VerifySetupBinding(ctx, db, p.Owner, p.Run); err != nil {
				return err
			}
		}
		var err error
		config, err = p.checkSource(ctx, db, setup)
		return err
	})
	return config, err
}

// Check the physical binding in the caller's transaction so a refused
// handoff also rolls back the claim transfer.
func (p Assignment) checkSource(ctx context.Context, db postgres.DBTX, setup bool) ([]byte, error) {
	if !p.matches() || (setup && p.Limits.ReadOnly) {
		return nil, postgrescapture.ErrOwnership
	}
	id := p.Identity
	ds, err := datasources.New().FindBySlug(ctx, db, id.OrganizationSlug, id.DataSourceSlug)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(ds.Config)
	if !ds.IsActive || (setup && ds.ReadOnly) || ds.Type != id.DataSourceType || int64(ds.ID) != p.Owner.DataSourceID || hex.EncodeToString(digest[:]) != id.ConfigVersion {
		return nil, postgrescapture.ErrOwnership
	}
	c := ds.Credential
	if c == nil || c.Kind != "static_secret" || c.Status != "active" || c.RevokedAt != nil || credentialssvc.RuntimeCredentialVersion(c.Slug, c.UpdatedAt) != id.CredentialVersion {
		return nil, postgrescapture.ErrOwnership
	}

	return ds.Config, nil
}
