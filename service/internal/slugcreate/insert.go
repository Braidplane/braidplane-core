// Package slugcreate handles collisions when a resource name supplies its slug.
package slugcreate

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
)

// Insert never changes an explicit slug. For generated slugs the insert is the
// authoritative check, including archived and permanently removed resources.
// Isolate the first attempt so a unique violation doesn't abort the caller's
// transaction or require repeating authorization and other writes.
func Insert[T any](
	ctx context.Context,
	tx postgres.DBTX,
	base slug.Slug,
	generated bool,
	conflict error,
	insert func(postgres.DBTX, slug.Slug) (T, error),
) (T, error) {
	if !generated {
		return insert(tx, base)
	}

	var value T
	attempt := func(db postgres.DBTX) error {
		var err error
		value, err = insert(db, base)
		return err
	}
	var err error
	if postgres.HasTransaction(ctx) {
		err = postgres.InSavepoint(ctx, tx, attempt)
	} else {
		err = attempt(tx)
	}
	if !xerror.Is(err, conflict) {
		return value, err
	}

	next, err := slug.WithRandomSuffix(base, 6)
	if err != nil {
		var zero T
		return zero, xerror.Unexpected().With(err)
	}
	return insert(tx, next)
}
