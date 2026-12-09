package datasourcessvc

import (
	"crypto/sha256"
	"fmt"

	"github.com/Braidplane/braidplane-core/pkg/connector/catalog"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	repods "github.com/Braidplane/braidplane-core/postgres/datasources"
)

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
	return nil
}
