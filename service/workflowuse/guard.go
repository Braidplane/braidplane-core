package workflowuse

import (
	"context"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
)

type guardKey struct{}

// Pin identifies the decision that must still hold when an encrypted request reaches a worker.
type Pin struct {
	Actor                                                 model.EventActor
	Scheduled                                             bool
	Organization, Source, Project, Environment, Operation slug.Slug
	Resolution, Digest                                    string
}

type Guard struct {
	HistoryDays, ReplayDays int
	Pin                     *Pin
	Organization, Source    slug.Slug
	Digest                  string
	Recheck                 func(context.Context) error
}

func WithGuard(ctx context.Context, g Guard) context.Context {
	return context.WithValue(ctx, guardKey{}, g)
}

func FromContext(ctx context.Context) (Guard, bool) {
	g, ok := ctx.Value(guardKey{}).(Guard)
	return g, ok
}

func Check(ctx context.Context) error {
	g, ok := FromContext(ctx)
	if !ok {
		return nil
	}
	if g.Digest == "" || g.Recheck == nil {
		return ErrDenied
	}
	return g.Recheck(ctx)
}
