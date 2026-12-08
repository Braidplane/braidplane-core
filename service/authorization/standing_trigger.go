package authorization

import (
	"context"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/Braidplane/braidplane-core/pkg/domain/model"
	"github.com/Braidplane/braidplane-core/pkg/slug"
	"github.com/Braidplane/braidplane-core/pkg/xerror"
	"github.com/Braidplane/braidplane-core/postgres"
	authstore "github.com/Braidplane/braidplane-core/postgres/authorization"
	"github.com/Braidplane/braidplane-core/postgres/dbgen"
	"github.com/Braidplane/braidplane-core/postgres/mcpauth"
)

type StandingTriggerTarget struct {
	Org, Project, Environment, Trigger, Pipeline slug.Slug
	Revision                                     int64
	ArtifactHandoff                              bool
}

type standingSchedulePublication struct {
	target  StandingTriggerTarget
	attempt slug.Slug
	run     slug.Slug
	jobID   int64
	actor   model.EventActor
}

// WithStandingSchedulePublication binds result writes and provider calls to a standing occurrence.
func WithStandingSchedulePublication(ctx context.Context, target StandingTriggerTarget, run slug.Slug, jobID int64, actor model.EventActor) context.Context {
	return context.WithValue(ctx, queuedPublicationKey{}, standingSchedulePublication{target: target, run: run, jobID: jobID, actor: actor})
}

// WithStandingScheduleRetryPublication binds writes and provider calls to the exact standing retry worker.
func WithStandingScheduleRetryPublication(ctx context.Context, target StandingTriggerTarget, attempt, run slug.Slug, jobID int64, actor model.EventActor) context.Context {
	return context.WithValue(ctx, queuedPublicationKey{}, standingSchedulePublication{
		target: target, attempt: attempt, run: run, jobID: jobID, actor: actor,
	})
}

// StandingSchedulePublication identifies the scope and retained run owned by a scheduled worker.
func StandingSchedulePublication(ctx context.Context) (StandingTriggerTarget, slug.Slug, model.EventActor, bool) {
	value, ok := ctx.Value(queuedPublicationKey{}).(standingSchedulePublication)
	return value.target, value.run, value.actor, ok
}

// CheckStandingScheduleRun requires the exact claimed occurrence as well as its current grant.
// Callers use the same consistent database snapshot for both checks and their protected work.
func CheckStandingScheduleRun(ctx context.Context, tx postgres.DBTX, target StandingTriggerTarget, run slug.Slug, jobID int64) (DelegatedPrincipal, error) {
	owned, err := dbgen.New(tx).HasOwnedStandingScheduleRun(ctx, dbgen.HasOwnedStandingScheduleRunParams{
		OrgSlug: target.Org.String(), ProjectSlug: target.Project.String(), EnvironmentSlug: target.Environment.String(),
		TriggerSlug: target.Trigger.String(), TriggerRevision: target.Revision, PipelineSlug: target.Pipeline.String(),
		RunSlug: run.String(), JobID: jobID,
	})
	if err != nil {
		return DelegatedPrincipal{}, xerror.Unexpected().With(err)
	}
	if !owned {
		return DelegatedPrincipal{}, ErrQueuedDelegationDenied
	}
	return CheckStandingTriggerDelegation(ctx, tx, target)
}

// StandingScheduleDeployment identifies the captured deployment selected for a standing occurrence.
type StandingScheduleDeployment struct {
	ID, Revision     int64
	ResolutionDigest string
	VersionHash      string
}

// FindStandingSchedulePin reads the captured deployment for the exact owned occurrence.
// A latest-deployed schedule has no capture and continues to use the current deployment.
func FindStandingSchedulePin(ctx context.Context, tx postgres.DBTX, versionHash string) (StandingScheduleDeployment, error) {
	standing, ok := ctx.Value(queuedPublicationKey{}).(standingSchedulePublication)
	if !ok {
		return StandingScheduleDeployment{}, ErrQueuedDelegationDenied
	}
	target := standing.target
	if standing.attempt != "" {
		_, capture, err := CheckStandingScheduleRetry(ctx, tx, target, standing.attempt, standing.run, standing.jobID)
		if err != nil {
			return StandingScheduleDeployment{}, err
		}
		if capture.VersionHash != versionHash {
			return StandingScheduleDeployment{}, ErrQueuedAuthorityLost
		}
		return capture, nil
	}
	row, err := dbgen.New(tx).FindOwnedStandingSchedulePin(ctx, dbgen.FindOwnedStandingSchedulePinParams{
		OrgSlug: target.Org.String(), ProjectSlug: target.Project.String(), EnvironmentSlug: target.Environment.String(),
		TriggerSlug: target.Trigger.String(), TriggerRevision: target.Revision, PipelineSlug: target.Pipeline.String(),
		RunSlug: standing.run.String(), JobID: standing.jobID,
	})
	if xerror.Is(err, pgx.ErrNoRows) {
		return StandingScheduleDeployment{}, ErrQueuedDelegationDenied
	}
	if err != nil {
		return StandingScheduleDeployment{}, xerror.Unexpected().With(err)
	}
	if !row.PinnedVersionHash.Valid {
		return StandingScheduleDeployment{}, nil
	}
	if row.PinnedVersionHash.String != versionHash || !row.PinnedDeploymentID.Valid ||
		!row.PinnedDeploymentRevision.Valid || !row.PinnedResolutionDigest.Valid {
		return StandingScheduleDeployment{}, ErrQueuedAuthorityLost
	}
	return StandingScheduleDeployment{
		ID: row.PinnedDeploymentID.Int64, Revision: row.PinnedDeploymentRevision.Int64,
		ResolutionDigest: row.PinnedResolutionDigest.String,
		VersionHash:      row.PinnedVersionHash.String,
	}, nil
}

// CheckStandingScheduleRetry resolves the original deployment for an exact retry owned by the active worker.
// An owned attempt with missing lineage can be canceled, but it cannot execute or publish.
func CheckStandingScheduleRetry(ctx context.Context, tx postgres.DBTX, target StandingTriggerTarget, attempt, run slug.Slug, jobID int64) (DelegatedPrincipal, StandingScheduleDeployment, error) {
	row, err := dbgen.New(tx).FindOwnedStandingScheduleRetry(ctx, dbgen.FindOwnedStandingScheduleRetryParams{
		OrgSlug: target.Org.String(), ProjectSlug: target.Project.String(), EnvironmentSlug: target.Environment.String(),
		TriggerSlug: target.Trigger.String(), TriggerRevision: target.Revision, PipelineSlug: target.Pipeline.String(),
		AttemptSlug: attempt.String(), RunSlug: run.String(), JobID: jobID,
	})
	if xerror.Is(err, pgx.ErrNoRows) {
		return DelegatedPrincipal{}, StandingScheduleDeployment{}, ErrQueuedDelegationDenied
	}
	if err != nil {
		return DelegatedPrincipal{}, StandingScheduleDeployment{}, xerror.Unexpected().With(err)
	}
	if !row.DeploymentID.Valid || !row.DeploymentRevision.Valid || !row.DeploymentResolutionDigest.Valid || !row.PipelineVersionSpecHash.Valid {
		return DelegatedPrincipal{}, StandingScheduleDeployment{}, ErrQueuedAuthorityLost
	}
	principal, err := CheckStandingTriggerDelegation(ctx, tx, target)
	if err != nil {
		return DelegatedPrincipal{}, StandingScheduleDeployment{}, err
	}
	return principal, StandingScheduleDeployment{
		ID: row.DeploymentID.Int64, Revision: row.DeploymentRevision.Int64,
		ResolutionDigest: row.DeploymentResolutionDigest.String,
		VersionHash:      row.PipelineVersionSpecHash.String,
	}, nil
}

// RequeueStandingScheduleRetry releases an owning worker before capture or provider execution began.
func RequeueStandingScheduleRetry(ctx context.Context, tx postgres.DBTX, attempt, run slug.Slug, jobID int64) error {
	updated, err := dbgen.New(tx).RequeueOwnedUnstartedStandingScheduleRetry(ctx, dbgen.RequeueOwnedUnstartedStandingScheduleRetryParams{
		AttemptSlug: attempt.String(), RunSlug: run.String(), JobID: jobID,
	})
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	if updated != 1 {
		return xerror.Unexpected().Detail("standing schedule retry is no longer an unstarted owned attempt")
	}
	return nil
}

// SaveStandingTriggerDelegation binds the exact revision in its activation transaction.
func SaveStandingTriggerDelegation(ctx context.Context, tx postgres.DBTX, target StandingTriggerTarget, operation string) error {
	return saveStandingTriggerDelegation(ctx, tx, target, operation, nil)
}

// SaveReviewedStandingTriggerDelegation binds a reviewed pin confirmation to the exact trigger revision.
func SaveReviewedStandingTriggerDelegation(ctx context.Context, tx postgres.DBTX, target StandingTriggerTarget, pin StandingScheduleDeployment) error {
	return saveStandingTriggerDelegation(ctx, tx, target, "updatePipelineTrigger", &pin)
}

func saveStandingTriggerDelegation(ctx context.Context, tx postgres.DBTX, target StandingTriggerTarget, operation string, reviewedPin *StandingScheduleDeployment) error {
	scopeOperation := operation
	if target.ArtifactHandoff {
		scopeOperation = standingArtifactTriggerScopeOperation(operation)
	}
	if reviewedPin != nil {
		if operation != "updatePipelineTrigger" || target.ArtifactHandoff ||
			reviewedPin.ID <= 0 || reviewedPin.Revision <= 0 || reviewedPin.ResolutionDigest == "" {
			return ErrQueuedDelegationDenied
		}
		scopeOperation = OperationConfirmPipelineTriggerPin
	}
	input := QueuedActorInput(Input{Operation: scopeOperation, OrgSlug: &target.Org}, DelegatedActor(ctx))
	principal, matches := delegationMatchesInput(ctx, input)
	credential, bound := ctx.Value(delegatedCredentialKey{}).(mcpauth.QueuedAuthorization)
	scopeKey := DelegationScopeKey(input.Source, scopeOperation)
	if !matches || !bound || credential.GrantID <= 0 || scopeKey == "" {
		return ErrQueuedDelegationDenied
	}
	credential.PrincipalID = principal.PrincipalID
	if err := checkQueuedCredential(ctx, tx, credential, input); err != nil {
		return err
	}
	params := dbgen.SaveStandingTriggerDelegationParams{
		OrgSlug: target.Org, ProjectSlug: target.Project, EnvironmentSlug: target.Environment,
		TriggerSlug: target.Trigger, TriggerRevision: target.Revision, ArtifactHandoff: target.ArtifactHandoff,
		Operation: operation, OperationScopeKey: scopeKey, PrincipalID: principal.PrincipalID,
		Issuer: credential.Issuer, Audience: credential.Audience,
	}
	if reviewedPin != nil {
		params.ReviewedDeploymentID = pgtype.Int8{Int64: reviewedPin.ID, Valid: true}
		params.ReviewedDeploymentRevision = pgtype.Int8{Int64: reviewedPin.Revision, Valid: true}
		params.ReviewedResolutionDigest = pgtype.Text{String: reviewedPin.ResolutionDigest, Valid: true}
	}
	if input.Source == SourceDelegatedUser {
		params.UserGrantID = pgtype.Int8{Int64: credential.GrantID, Valid: true}
	} else {
		machine, err := mcpauth.AuthenticateMachineAccessToken(ctx, tx, mcpauth.Issuance{
			Issuer: credential.Issuer, Audience: credential.Audience,
		}, target.Org, credential.CredentialHash)
		if xerror.Is(err, mcpauth.ErrNotFound) || (err == nil && (machine.ClientID == "" || machine.GrantID != credential.GrantID)) {
			return ErrQueuedAuthorityLost
		}
		if err != nil {
			return err
		}
		params.MachineClientID = pgtype.Text{String: machine.ClientID, Valid: true}
	}
	count, err := dbgen.New(tx).SaveStandingTriggerDelegation(ctx, params)
	if err != nil {
		return xerror.Unexpected().With(err)
	}
	if count != 1 {
		return ErrQueuedDelegationDenied
	}
	_, err = CheckStandingTriggerDelegation(ctx, tx, target)
	return err
}

// CheckStandingTriggerDelegation rechecks the originating grant or registration and
// current policy for the trigger and deployed pipeline. An absent binding denies.
func CheckStandingTriggerDelegation(ctx context.Context, tx postgres.DBTX, target StandingTriggerTarget) (DelegatedPrincipal, error) {
	return checkStandingTriggerDelegation(ctx, tx, target, nil, nil)
}

// CheckStandingCompletionDelegation requires the captured endpoints and the live trigger grant.
func CheckStandingCompletionDelegation(ctx context.Context, tx postgres.DBTX, target StandingTriggerTarget, completion model.StandingCompletionOrigin) (DelegatedPrincipal, error) {
	if completion.TriggerID <= 0 || completion.UpstreamPipeline == "" ||
		completion.UpstreamPipelineID <= 0 || completion.DownstreamPipelineID <= 0 {
		return DelegatedPrincipal{}, ErrQueuedAuthorityLost
	}
	_, err := dbgen.New(tx).LockStandingCompletionRevision(ctx, dbgen.LockStandingCompletionRevisionParams{
		OrgSlug: target.Org, ProjectSlug: target.Project, EnvironmentSlug: target.Environment, TriggerSlug: target.Trigger,
		TriggerID: completion.TriggerID, TriggerRevision: target.Revision, PipelineID: completion.DownstreamPipelineID,
	})
	if xerror.Is(err, pgx.ErrNoRows) {
		return DelegatedPrincipal{}, ErrQueuedAuthorityLost
	}
	if err != nil {
		return DelegatedPrincipal{}, xerror.Unexpected().With(err)
	}
	return checkStandingTriggerDelegation(ctx, tx, target, nil, &completion)
}

// CheckStandingPreflightSchemaAccess checks a selected source under the same live
// trigger authority. The caller must fence the exact preflight and its resolved source set.
func CheckStandingPreflightSchemaAccess(ctx context.Context, tx postgres.DBTX, target StandingTriggerTarget, source slug.Slug, sourceID int64) (DelegatedPrincipal, error) {
	if source == "" || sourceID <= 0 {
		return DelegatedPrincipal{}, ErrQueuedDelegationDenied
	}
	refresh := Input{
		Operation: "refreshDataSourceSchema", Resource: model.ResourceDataSources, Action: model.Update,
		Target:           model.AuthorizationTarget{Kind: "datasources", Slug: source},
		ExpectedTargetID: fmt.Sprintf("datasources:%d", sourceID),
	}
	return checkStandingTriggerDelegation(ctx, tx, target, &refresh, nil)
}

func checkStandingTriggerDelegation(ctx context.Context, tx postgres.DBTX, target StandingTriggerTarget, additional *Input, completion *model.StandingCompletionOrigin) (DelegatedPrincipal, error) {
	binding, err := dbgen.New(tx).FindStandingTriggerDelegation(ctx, dbgen.FindStandingTriggerDelegationParams{
		OrgSlug: target.Org, ProjectSlug: target.Project, EnvironmentSlug: target.Environment,
		TriggerSlug: target.Trigger, TriggerRevision: target.Revision, PipelineSlug: target.Pipeline.String(),
	})
	if xerror.Is(err, pgx.ErrNoRows) {
		return DelegatedPrincipal{}, ErrQueuedAuthorityLost
	}
	if err != nil {
		return DelegatedPrincipal{}, xerror.Unexpected().With(err)
	}
	principal := DelegatedPrincipal{
		Organization: target.Org, User: slug.Slug(binding.UserSlug), APIKey: slug.Slug(binding.ApiKeySlug), PrincipalID: binding.PrincipalID,
	}
	scopeKey := DelegationScopeKey(principal.Source(), binding.Operation)
	if binding.ArtifactHandoff {
		scopeKey = StandingArtifactTriggerScopeKey(principal.Source(), binding.Operation)
	} else if binding.OperationScopeKey == StandingReviewedTriggerPinScopeKey(principal.Source(), binding.Operation) {
		scopeKey = binding.OperationScopeKey
	}
	if !binding.CurrentRevision.Bool || scopeKey == "" || scopeKey != binding.OperationScopeKey {
		return DelegatedPrincipal{}, ErrQueuedAuthorityLost
	}
	trigger := Input{
		Resource: model.ResourcePipelineTriggers, Action: model.Update,
		Target:           model.AuthorizationTarget{Kind: "pipeline_triggers", Slug: target.Trigger, ProjectSlug: target.Project, EnvironmentSlug: target.Environment},
		ExpectedTargetID: fmt.Sprintf("pipeline_triggers:%d", binding.TriggerID),
	}
	if binding.Operation == "createPipelineTrigger" {
		trigger.Action = model.Create
		trigger.Target.Kind, trigger.Target.Slug = "project_environments", ""
		trigger.ExpectedTargetID = fmt.Sprintf("project_environments:%d", binding.ProjectEnvironmentID)
	}
	execute := Input{
		Resource: model.ResourcePipelines, Action: model.Execute,
		Target:           model.AuthorizationTarget{Kind: "deployed_pipelines", Slug: target.Pipeline, ProjectSlug: target.Project, EnvironmentSlug: target.Environment},
		ExpectedTargetID: fmt.Sprintf("pipelines:%d", binding.PipelineID),
	}
	trigger.Operation, execute.Operation = binding.Operation, binding.Operation
	checks := []Input{trigger, execute}
	if completion != nil {
		if int64(binding.TriggerID) != completion.TriggerID || binding.PipelineID != completion.DownstreamPipelineID {
			return DelegatedPrincipal{}, ErrQueuedAuthorityLost
		}
		switch binding.Operation {
		case "createPipelineTrigger":
			update := trigger
			update.Action = model.Update
			checks = append(checks, update)
		case "updatePipelineTrigger":
		default:
			return DelegatedPrincipal{}, ErrQueuedAuthorityLost
		}
		upstream := Input{
			Operation: binding.Operation, Resource: model.ResourcePipelines, Action: model.Read,
			Target:           model.AuthorizationTarget{Kind: "pipelines", ProjectSlug: target.Project, Slug: completion.UpstreamPipeline},
			ExpectedTargetID: fmt.Sprintf("pipelines:%d", completion.UpstreamPipelineID),
		}
		downstream := upstream
		downstream.Target.Slug = target.Pipeline
		downstream.ExpectedTargetID = execute.ExpectedTargetID
		checks = append(checks, upstream, downstream)
	}
	if additional != nil {
		childScope := DelegationScopeKey(principal.Source(), additional.Operation)
		if childScope == "" || !slices.Contains(binding.OperationScopeKeys, childScope) {
			return DelegatedPrincipal{}, ErrQueuedAuthorityLost
		}
		checks = append(checks, *additional)
	}
	for _, input := range checks {
		input.OrgSlug, input.Source = &target.Org, principal.Source()
		input.UserSlug, input.APIKeySlug = principal.User, principal.APIKey
		facts, err := authstore.Resolve(ctx, tx, target.Org, principal.User, principal.APIKey, input.Target)
		if err != nil {
			return DelegatedPrincipal{}, err
		}
		if facts.PrincipalID != principal.PrincipalID || !permitsOperation(input, facts) {
			return DelegatedPrincipal{}, ErrQueuedAuthorityLost
		}
		allowed, err := evaluateTenant(ctx, input, facts)
		if err != nil {
			return DelegatedPrincipal{}, err
		}
		if !allowed {
			return DelegatedPrincipal{}, ErrQueuedAuthorityLost
		}
	}
	return principal, nil
}
