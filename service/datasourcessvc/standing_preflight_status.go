package datasourcessvc

import (
	"context"

	"github.com/jackc/pgx/v5"

	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
	"github.com/Braidplane/braidplane-core/service/authorization"
)

// ReadStandingPreflightSchema reads only an attempt owned by the active preflight.
func (s *service) ReadStandingPreflightSchema(ctx context.Context, worker authorization.StandingPreflightWorker, dsSlug slug.Slug) (*DataSource, error) {
	if worker.JobID <= 0 || worker.JobID != authorization.QueuedJobID(ctx) || authorization.DelegatedSource(ctx) != "" {
		return nil, authorization.ErrQueuedDelegationDenied
	}
	return postgres.InRead(ctx, s.txm, func(ctx context.Context, tx postgres.DBTX) (*DataSource, error) {
		target := worker.Target
		sourceID, err := dbgen.New(tx).FindCurrentStandingPreflightSchemaSource(ctx, dbgen.FindCurrentStandingPreflightSchemaSourceParams{
			OrgSlug: target.Org, ProjectSlug: target.Project, EnvironmentSlug: target.Environment,
			TriggerSlug: target.Trigger, TriggerRevision: target.Revision, PipelineSlug: target.Pipeline.String(),
			DataSourceSlug: dsSlug, PreflightJobID: worker.JobID, ScheduledFireAt: postgres.ToTimestamptz(worker.ScheduledFireAt),
		})
		if xerror.Is(err, pgx.ErrNoRows) {
			return nil, ErrDataSourceNotFound
		}
		if err != nil {
			return nil, xerror.Unexpected().With(err)
		}
		if _, err := authorization.CheckStandingPreflightSchemaAccess(ctx, tx, worker.Target, dsSlug, int64(sourceID)); err != nil {
			return nil, err
		}
		return s.findBySlug(ctx, tx, worker.Target.Org, dsSlug)
	})
}

func (s ServiceWithLogging) ReadStandingPreflightSchema(ctx context.Context, worker authorization.StandingPreflightWorker, dsSlug slug.Slug) (*DataSource, error) {
	service, ok := s._base.(interface {
		ReadStandingPreflightSchema(context.Context, authorization.StandingPreflightWorker, slug.Slug) (*DataSource, error)
	})
	if !ok {
		return nil, ErrDelegatedSchemaUnavailable
	}
	return service.ReadStandingPreflightSchema(ctx, worker, dsSlug)
}
