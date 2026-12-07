package authorization

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/ptr"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
)

// StandingPreflightWorker identifies the owning worker of one scheduled preflight.
type StandingPreflightWorker struct {
	Target          StandingTriggerTarget
	ScheduledFireAt time.Time
	JobID           int64
}

// BindStandingPreflightSchemaJob binds an admitted schema import to its active preflight worker.
func BindStandingPreflightSchemaJob(ctx context.Context, tx postgres.DBTX, worker StandingPreflightWorker, jobID int64, source slug.Slug, sourceID int64, request json.RawMessage) error {
	principal, err := CheckStandingPreflightSchemaAccess(ctx, tx, worker.Target, source, sourceID)
	if err != nil {
		return err
	}
	if !standingSchemaActorMatches(request, principal.EventActor()) {
		return ErrQueuedDelegationDenied
	}
	target := worker.Target
	rows, err := dbgen.New(tx).BindStandingPreflightSchemaJob(ctx, dbgen.BindStandingPreflightSchemaJobParams{
		ChildJobID: jobID, DataSourceID: sourceID, OrgSlug: target.Org, ProjectSlug: target.Project,
		EnvironmentSlug: target.Environment, TriggerSlug: target.Trigger, PipelineSlug: target.Pipeline.String(),
		TriggerRevision: target.Revision, ScheduledFireAt: pgtype.Timestamptz{Time: worker.ScheduledFireAt, Valid: true},
		PreflightJobID: worker.JobID, Request: request,
		RefreshScopeKey: DelegationScopeKey(principal.Source(), "refreshDataSourceSchema"),
	})
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	if rows != 1 {
		return ErrQueuedDelegationDenied
	}
	return nil
}

// CheckStandingPreflightSchemaJob also checks the origin's live policy after the preflight worker has yielded.
func CheckStandingPreflightSchemaJob(ctx context.Context, tx postgres.DBTX, jobID int64, request json.RawMessage) (DelegatedPrincipal, error) {
	row, err := dbgen.New(tx).LookupOwnedStandingPreflightSchemaJob(ctx, dbgen.LookupOwnedStandingPreflightSchemaJobParams{
		JobID: jobID, Request: request,
	})
	if xerror.Is(err, pgx.ErrNoRows) {
		current, err := dbgen.New(tx).HasCurrentStandingPreflightSchemaAttempt(ctx, dbgen.HasCurrentStandingPreflightSchemaAttemptParams{
			JobID: jobID, Request: request,
		})
		if err != nil {
			return DelegatedPrincipal{}, xerror.Unexpected().With(err)
		}
		if current {
			return DelegatedPrincipal{}, ErrQueuedAuthorityLost
		}
		return DelegatedPrincipal{}, ErrQueuedDelegationDenied
	}
	if err != nil {
		return DelegatedPrincipal{}, xerror.Unexpected().With(err)
	}
	target := StandingTriggerTarget{
		Org: slug.Slug(row.OrgSlug), Project: slug.Slug(row.ProjectSlug), Environment: slug.Slug(row.EnvironmentSlug), Trigger: slug.Slug(row.TriggerSlug),
		Revision: row.TriggerRevision, Pipeline: slug.Slug(row.PipelineSlug),
	}
	principal, err := CheckStandingPreflightSchemaAccess(ctx, tx, target, slug.Slug(row.DataSourceSlug), row.DataSourceID)
	if err != nil {
		return DelegatedPrincipal{}, err
	}
	if !standingSchemaActorMatches(request, principal.EventActor()) {
		return DelegatedPrincipal{}, ErrQueuedDelegationDenied
	}
	if row.RefreshScopeKey.String != DelegationScopeKey(principal.Source(), "refreshDataSourceSchema") {
		return DelegatedPrincipal{}, ErrQueuedAuthorityLost
	}
	return principal, nil
}

// RefuseStandingSchemaJobAsNative prevents an altered job from using native schema authority.
func RefuseStandingSchemaJobAsNative(ctx context.Context, tx postgres.DBTX, jobID int64) error {
	found, err := dbgen.New(tx).HasStandingPreflightSchemaJob(ctx, jobID)
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	if found {
		return ErrQueuedDelegationDenied
	}
	return nil
}

func standingSchemaActorMatches(request json.RawMessage, expected model.EventActor) bool {
	var payload struct {
		Actor model.EventActor `json:"actor"`
	}
	if json.Unmarshal(request, &payload) != nil {
		return false
	}
	return payload.Actor.Type == expected.Type && ptr.Value(payload.Actor.Slug) == ptr.Value(expected.Slug)
}
