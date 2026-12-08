package proofcandidates

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
)

type (
	mappingScopeKey struct{}
	mappingScope    struct {
		org       slug.Slug
		id        int64
		lockWrite func(context.Context, postgres.DBTX) error
	}
)

// WithAdmittedMapping carries the mapping selected by a worker's retained authority check.
func WithAdmittedMapping(ctx context.Context, org slug.Slug, id int64, lockWrite func(context.Context, postgres.DBTX) error) context.Context {
	return context.WithValue(ctx, mappingScopeKey{}, mappingScope{org: org, id: id, lockWrite: lockWrite})
}

// LockAdmittedMappingWrite fences the retained origin inside the mutation transaction.
func LockAdmittedMappingWrite(ctx context.Context, tx postgres.DBTX, org slug.Slug, id int64) (bool, error) {
	scope, ok := ctx.Value(mappingScopeKey{}).(mappingScope)
	if !ok {
		return false, nil
	}
	if scope.org != org || scope.id != id || scope.lockWrite == nil {
		return true, ErrMappingTargetNotFound
	}
	return true, scope.lockWrite(ctx, tx)
}

// AdmittedMappingID returns zero for ordinary calls and for a different tenant.
func AdmittedMappingID(ctx context.Context, org slug.Slug) int64 {
	scope, _ := ctx.Value(mappingScopeKey{}).(mappingScope)
	if scope.org == org {
		return scope.id
	}
	return 0
}
