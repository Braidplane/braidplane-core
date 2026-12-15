package datasourcessvc

import (
	"crypto/sha256"
	"fmt"

	bq "github.com/Braidplane/braidplane-core/pkg/connector/bigquery"
	"github.com/Braidplane/braidplane-core/pkg/connector/catalog"
	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	repods "github.com/Braidplane/braidplane-core/postgres/datasources"
	"github.com/Braidplane/braidplane-core/service/credentialssvc"
)

// CanRequestBigQueryWrites identifies a connection eligible for fresh consent.
func (ds *DataSource) CanRequestBigQueryWrites() bool {
	c := ds.Credential
	return ds.Type == model.DataSourceTypeBigQuery && ds.ReadOnly && ds.IsActive &&
		c != nil && c.Kind == credentialssvc.CredentialKindOAuth2Grant && c.Status == credentialssvc.CredentialStatusActive &&
		c.OAuth.Provider == ds.Type.String() && c.OAuth.Account.ID != "" && bq.AllowsMode(c.OAuth.Scopes, true)
}

// CheckWriteGrant also blocks direct promotion of a legacy full grant. Only
// a verified write-consent callback may remove the local read-only restriction.
func (ds *DataSource) CheckWriteGrant() error {
	if ds.Type == model.DataSourceTypeBigQuery && ds.Credential != nil && ds.Credential.Kind == credentialssvc.CredentialKindOAuth2Grant &&
		(ds.ReadOnly || ds.Credential.OAuth.Provider != ds.Type.String() || !bq.AllowsMode(ds.Credential.OAuth.Scopes, false)) {
		return ErrDataSourceReadOnly.WithPublicDetail("To enable writes, open the BigQuery connection settings and review write access with Google.")
	}
	return nil
}

// WriteModeReviewDigest identifies the shown source and its current revision.
func (ds *DataSource) WriteModeReviewDigest(org slug.Slug) string {
	var credentialVersion string
	if ds.Credential != nil {
		credentialVersion = fmt.Sprintf("%s/%d/%s", ds.Credential.Slug, ds.Credential.UpdatedAt.UnixNano(), ds.Credential.Status.String())
	}
	raw := fmt.Appendf(nil, "%s/%s/%s/%d/%d/%d/%t/%t/%s", org, ds.Slug, ds.Type, ds.CreatedAt.UnixNano(), ds.UpdatedAt.UnixNano(), ds.ConnectionRevision, ds.ReadOnly, ds.IsActive, credentialVersion)
	return fmt.Sprintf("sha256:%x", sha256.Sum256(raw))
}

func checkWriteModeReview(org slug.Slug, stored *repods.DataSource, digest string) error {
	if digest == "" {
		return nil
	}
	ds, err := toDataSourceFromRepo(stored)
	if err != nil {
		return err
	}
	if !ds.ReadOnly || ds.WriteModeReviewDigest(org) != digest {
		return ErrConnectionTestConflict.WithPublicDetail("The saved source changed. Request a new write-mode review.")
	}
	descriptor, known := catalog.DescriptorFor(ds.Type)
	if !known || descriptor.ForcedReadOnly || !descriptor.SupportsPipelineSink {
		return ErrInvalidInput.WithPublicDetail("The saved connector is read-only.")
	}
	return ds.CheckWriteGrant()
}
