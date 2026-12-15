// Package schemacache coordinates schema invalidation across source and credential changes.
package schemacache

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/datasources"
)

// Invalidate retires the current import and its snapshot in the caller's transaction.
// Reset first so an old worker cannot publish its result after the snapshot is removed.
func Invalidate(ctx context.Context, tx postgres.DBTX, repo datasources.SchemaMetadataRepository, org, source slug.Slug) error {
	if _, err := repo.ResetImportByDataSourceSlug(ctx, tx, org, source); err != nil {
		return xerror.Wrapf("reset schema import: %w", err)
	}
	if err := repo.DeleteByDataSourceSlug(ctx, tx, org, source); err != nil {
		return xerror.Wrapf("clear cached schema: %w", err)
	}
	return nil
}
