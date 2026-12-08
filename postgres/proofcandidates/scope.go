package proofcandidates

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/slug"
)

type (
	mappingScopeKey struct{}
	mappingScope    struct {
		org slug.Slug
		id  int64
	}
)

// WithAdmittedMapping carries the mapping selected by a worker's retained authority check.
func WithAdmittedMapping(ctx context.Context, org slug.Slug, id int64) context.Context {
	return context.WithValue(ctx, mappingScopeKey{}, mappingScope{org: org, id: id})
}

// AdmittedMappingID returns zero for ordinary calls and for a different tenant.
func AdmittedMappingID(ctx context.Context, org slug.Slug) int64 {
	scope, _ := ctx.Value(mappingScopeKey{}).(mappingScope)
	if scope.org == org {
		return scope.id
	}
	return 0
}
