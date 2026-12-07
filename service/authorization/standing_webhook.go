package authorization

import (
	"context"
	"math"

	"github.com/jackc/pgx/v5"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/ptr"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
)

type StandingWebhookTarget struct {
	StandingTriggerTarget
	ReceiverID, DeliveryID string
	DeliveryRecordID       int64
	Run                    slug.Slug
	Attempt                int
	FinalizeOnly           bool
}

type standingWebhookPublication struct {
	target StandingWebhookTarget
	jobID  int64
	actor  model.EventActor
}

// WithStandingWebhookPublication binds a delivery worker to its exact attempt and original actor.
func WithStandingWebhookPublication(ctx context.Context, target StandingWebhookTarget, jobID int64, actor model.EventActor) context.Context {
	return context.WithValue(ctx, queuedPublicationKey{}, standingWebhookPublication{target: target, jobID: jobID, actor: actor})
}

// StandingWebhookPublication identifies the delivery and actor held by the worker.
func StandingWebhookPublication(ctx context.Context) (StandingWebhookTarget, model.EventActor, bool) {
	value, ok := ctx.Value(queuedPublicationKey{}).(standingWebhookPublication)
	return value.target, value.actor, ok
}

// CheckStandingWebhookRun proves exact ownership before checking the originating grant.
// Callers use the same consistent database snapshot for both checks and their protected work.
func CheckStandingWebhookRun(ctx context.Context, tx postgres.DBTX, target StandingWebhookTarget, jobID int64) (DelegatedPrincipal, error) {
	principal, _, err := checkStandingWebhookRun(ctx, tx, target, jobID)
	return principal, err
}

// FindStandingWebhookDeployment resolves the retained plan for a pinned delivery or retry.
func FindStandingWebhookDeployment(ctx context.Context, tx postgres.DBTX, versionHash string) (StandingScheduleDeployment, error) {
	standing, ok := ctx.Value(queuedPublicationKey{}).(standingWebhookPublication)
	if !ok || standing.target.FinalizeOnly {
		return StandingScheduleDeployment{}, ErrQueuedDelegationDenied
	}
	_, owner, err := checkStandingWebhookRun(ctx, tx, standing.target, standing.jobID)
	if err != nil {
		return StandingScheduleDeployment{}, err
	}
	if standing.target.Attempt == 1 && owner.VersionHash == "" {
		return StandingScheduleDeployment{}, nil
	}
	if owner.VersionHash == "" || owner.VersionHash != versionHash || owner.DeploymentID <= 0 ||
		owner.DeploymentRevision <= 0 || owner.ResolutionDigest == "" {
		return StandingScheduleDeployment{}, ErrQueuedAuthorityLost
	}
	return StandingScheduleDeployment{
		ID: owner.DeploymentID, Revision: owner.DeploymentRevision,
		ResolutionDigest: owner.ResolutionDigest, VersionHash: owner.VersionHash,
	}, nil
}

func checkStandingWebhookRun(ctx context.Context, tx postgres.DBTX, target StandingWebhookTarget, jobID int64) (DelegatedPrincipal, dbgen.FindOwnedStandingWebhookRunRow, error) {
	if jobID <= 0 || target.Attempt < 1 || target.Attempt > math.MaxInt32 || target.DeliveryRecordID < 1 {
		return DelegatedPrincipal{}, dbgen.FindOwnedStandingWebhookRunRow{}, ErrQueuedDelegationDenied
	}
	owner, err := dbgen.New(tx).FindOwnedStandingWebhookRun(ctx, dbgen.FindOwnedStandingWebhookRunParams{
		OrgSlug: target.Org, ProjectSlug: target.Project, EnvironmentSlug: target.Environment, TriggerSlug: target.Trigger,
		PipelineSlug: target.Pipeline.String(), TriggerRevision: target.Revision, RunSlug: target.Run.String(), JobID: jobID,
		ReceiverID: target.ReceiverID, DeliveryID: target.DeliveryID,
		AttemptNumber: int32(target.Attempt), DeliveryRecordID: target.DeliveryRecordID, FinalizeOnly: target.FinalizeOnly,
	})
	if xerror.Is(err, pgx.ErrNoRows) {
		return DelegatedPrincipal{}, dbgen.FindOwnedStandingWebhookRunRow{}, ErrQueuedDelegationDenied
	}
	if err != nil {
		return DelegatedPrincipal{}, dbgen.FindOwnedStandingWebhookRunRow{}, xerror.Unexpected().With(err)
	}
	if !owner.CurrentAuthority {
		return DelegatedPrincipal{}, dbgen.FindOwnedStandingWebhookRunRow{}, ErrQueuedAuthorityLost
	}
	principal, err := CheckStandingTriggerDelegation(ctx, tx, target.StandingTriggerTarget)
	if err != nil {
		return DelegatedPrincipal{}, dbgen.FindOwnedStandingWebhookRunRow{}, err
	}
	actor := principal.EventActor()
	if !owner.SourceActorSlug.Valid || owner.SourceActorSlug.String != ptr.Value(actor.Slug).String() ||
		owner.SourceActorType != actor.Type.String() {
		return DelegatedPrincipal{}, dbgen.FindOwnedStandingWebhookRunRow{}, ErrQueuedDelegationDenied
	}
	return principal, owner, nil
}
