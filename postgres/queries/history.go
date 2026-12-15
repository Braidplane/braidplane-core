package queries

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/postgres"
)

type (
	historyKey    struct{}
	historyFilter struct {
		tx                     postgres.DBTX
		org, source, operation slug.Slug
		revision               int64
		save                   bool
		after                  pgtype.Timestamptz
	}
)

// WithHistoryFilter carries the service's checked SQL parameters only within
// the transaction holding the decision lock.
func WithHistoryFilter(ctx context.Context, tx postgres.DBTX, org, source, operation slug.Slug, rev int64, save bool, after time.Time) context.Context {
	return context.WithValue(ctx, historyKey{}, historyFilter{tx, org, source, operation, rev, save, pgtype.Timestamptz{Time: after, Valid: true}})
}

func filterFor(ctx context.Context, tx postgres.DBTX, org, source, operation slug.Slug, save bool) historyFilter {
	f, ok := ctx.Value(historyKey{}).(historyFilter)
	if !ok || f.tx != tx || f.org != org || f.source != source || f.operation != operation || f.save != save {
		return historyFilter{}
	}
	return f
}
